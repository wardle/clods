(ns com.eldrix.clods.serve-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [com.eldrix.clods.core :as clods]
            [com.eldrix.clods.http :as http]
            [com.eldrix.clods.serve :as serve]
            [io.pedestal.connector :as conn]))

(def ^:dynamic *port* nil)

(defn server-fixture [f]
  (with-open [svc (clods/open-index {:f "latest-clods.db" :nhspd-file "latest-nhspd.db"})]
    (let [port (http/free-port)
          server (serve/start-server svc port false)]
      (try
        (binding [*port* port] (f))
        (finally (conn/stop! server))))))

(use-fixtures :once server-fixture)

(defn fetch
  "Returns the status and the parsed JSON body, if successful, of a request."
  [path]
  (let [{:keys [status body]} (http/http-get *port* path "application/json")]
    [status (when (= 200 status) (json/read-str body :key-fn keyword))]))

(defn search-codes [query]
  (let [[status orgs] (fetch (str "/ods/v1/search?" query))]
    (is (= 200 status))
    (into #{} (map #(get-in % [:orgId :extension])) orgs)))

(deftest fetch-by-identifier
  (is (= "UNIVERSITY HOSPITAL OF WALES" (:name (second (fetch "/ods/v1/organisation/7A4BV")))))
  (is (= "CF14 4XW" (:PCD2 (second (fetch "/ods/v1/postcode/CF144XW")))))
  (is (= 404 (first (fetch "/ods/v1/organisation/ZZZZZZ"))))
  (testing "free text that is not a postcode"
    (is (= 404 (first (fetch "/ods/v1/postcode/N%2FA"))))))

(deftest search
  (is (contains? (search-codes "s=university%20hospital%20wales") "7A4BV"))
  (is (contains? (search-codes "name=university%20hospital%20wales") "7A4BV"))
  (testing "near a location"
    (let [by-postcode (search-codes "from-postcode=CF144XW&range=500")
          by-coordinates (search-codes "from-lat=51.5072&from-long=-3.1906&range=500")]
      (is (contains? by-postcode "7A4BV"))
      (is (contains? by-coordinates "7A4BV"))
      (is (not (contains? by-coordinates "7A3B7")) "Princess of Wales Hospital is in Bridgend"))))

(deftest search-without-criterion
  (doseq [query ["" "s=" "s=%20" "active=true" "range=1000" "limit=5" "from-lat=51.5"]]
    (is (= 400 (first (fetch (str "/ods/v1/search?" query)))) query)))
