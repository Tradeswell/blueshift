(ns uswitch.blueshift.s3-test
  (:require [clojure.string :as str]
            [clojure.test :refer (deftest testing is are)]
            [clojure.tools.logging.test :refer (logged? the-log with-log)]
            [uswitch.blueshift.redshift :as redshift]
            [uswitch.blueshift.s3 :as s3]))

(def ^:private directory "data_source=amazon_dsp/data_type=site_day/")

(defn- objects [& sizes]
  (map-indexed (fn [i size] {:key (format "%s%04d.csv" directory i) :size size}) sizes))

(def ^:private table-manifest
  (s3/map->Manifest {:table        "raw_marketing_partner_site_day"
                     :schema       "tradeswell_data_warehouse_dev"
                     :pk-columns   ["partner_company_id"]
                     :columns      ["partner_company_id"]
                     :jdbc-url     "jdbc:postgresql://localhost:5439/tradeswell"
                     :username     "tradeswell"
                     :password     ""
                     :add-status   true
                     :strategy     "delete-null-marketplace-merge-pk"
                     :data-pattern #".*csv$"}))

(defn- scan [max-files max-bytes listing]
  (with-redefs [s3/list-all-objects (fn [_] listing)
                s3/manifest         (fn [_ _] table-manifest)
                s3/max-batch-files  max-files
                s3/max-batch-bytes  max-bytes]
    (#'s3/step-scan "bucket" directory)))

(deftest batch-closes-at-the-first-bound-reached
  (are [max-files max-bytes sizes expected] (= expected (count (s3/take-batch max-files max-bytes (apply objects sizes))))
    3   100 [10 10 10 10] 3
    10  30  [10 10 10 10] 3
    10  29  [10 10 10 10] 2
    10  100 [10 10 10 10] 4
    10  5   [10 10 10 10] 1
    10  15  [10 90 1]     1
    10  15  [90 1 1]      1
    10  15  []            0))

(deftest limit-reached-names-the-bound-that-closed-the-batch
  (are [max-files max-bytes sizes expected]
       (let [listing (apply objects sizes)]
         (= expected (s3/limit-reached max-files (s3/take-batch max-files max-bytes listing) listing)))
    3  100 [10 10 10 10] "files"
    10 30  [10 10 10 10] "bytes"
    10 5   [10 10]       "bytes"
    10 100 [10 10 10 10] "none"
    4  100 [10 10 10 10] "none"
    10 5   [10]          "none"))

(deftest scan-hands-over-the-batch-and-its-bytes
  (let [listing (cons {:key (str directory "manifest.edn") :size 5000} (objects 10 20 40 80))
        keys-of (comp vec (partial map :key))]
    (testing "the byte budget closes the batch, and the manifest's own size is not counted"
      (let [{:keys [state files batch-bytes limit-reached]} (scan 1000 70 listing)]
        (is (= :load state))
        (is (= (keys-of (take 3 (rest listing))) files))
        (is (= 70 batch-bytes))
        (is (= "bytes" limit-reached))))
    (testing "a folder under both limits loads whole, and its manifest is not a leftover"
      (let [{:keys [files batch-bytes limit-reached]} (scan 1000 1000 listing)]
        (is (= (keys-of (rest listing)) files))
        (is (= 150 batch-bytes))
        (is (= "none" limit-reached))))
    (testing "small files fill the batch to the file cap"
      (let [{:keys [files batch-bytes limit-reached]} (scan 1000 s3/default-max-batch-bytes (apply objects (repeat 1500 8192)))]
        (is (= 1000 (count files)))
        (is (= (* 1000 8192) batch-bytes))
        (is (= "files" limit-reached))))))

(deftest successive-scans-load-every-file-once
  (let [listing (apply objects [40 40 200 10 10 10 90 5])
        batches (->> (iterate (fn [[_ left]]
                                (let [files (:files (scan 3 100 left))]
                                  [files (remove (comp (set files) :key) left)]))
                              [nil listing])
                     rest
                     (map first)
                     (take-while seq))]
    (is (= [2 1 3 2] (map count batches)))
    (is (= (map :key listing) (apply concat batches)))))

(deftest byte-budget-env-value
  (testing "the default is 1 GiB"
    (is (= 1073741824 s3/default-max-batch-bytes)))
  (testing "a usable value is used, and an unset one is the default, both silently"
    (with-log
      (is (= 500 (s3/parse-max-batch-bytes "500")))
      (is (= 500 (s3/parse-max-batch-bytes " 500 ")))
      (is (= s3/default-max-batch-bytes (s3/parse-max-batch-bytes nil)))
      (is (empty? (the-log)))))
  (doseq [bad ["" "  " "abc" "1GB" "1.5" "0" "-5"]]
    (testing (pr-str bad)
      (with-log
        (is (= s3/default-max-batch-bytes (s3/parse-max-batch-bytes bad)))
        (is (logged? 'uswitch.blueshift.s3 :warn #"Invalid BLUESHIFT_MAX_BATCH_BYTES"))))))

(deftest load-log-line-reports-bytes-beside-the-file-count
  (with-redefs [redshift/put-manifest (fn [_ _] {:key "m.manifest" :url "s3://bucket/m.manifest"})
                redshift/load-table   (fn [_ _] nil)
                s3/delete-object      (fn [_ _] nil)
                s3/max-batch-files    1000
                s3/max-batch-bytes    100]
    (with-log
      (let [world (#'s3/progress {:state :load :table-manifest table-manifest :files ["a.csv" "b.csv"]
                                  :batch-bytes 70 :limit-reached "bytes"}
                                 {:bucket "bucket" :directory directory})]
        (is (= {:state :delete :files ["a.csv" "b.csv"]} world))
        (is (some #(str/includes? (:message %) "Importing 2 data files (70 bytes; limits 1000 files, 100 bytes; limit reached: bytes) to table raw_marketing_partner_site_day")
                  (the-log)))))))
