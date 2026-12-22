(ns com.eldrix.clods.fhir.r4.serve-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [com.eldrix.clods.core :as clods]
            [com.eldrix.clods.fhir.r4.serve :as serve]
            [com.eldrix.clods.http :as http])
  (:import (ca.uhn.fhir.context FhirContext)
           (org.hl7.fhir.r4.model Bundle Organization)))

(def ^:dynamic *port* nil)
(def fhir-context (delay (FhirContext/forR4)))

(defn server-fixture [f]
  (with-open [svc (clods/open-index {:f "latest-clods.db" :nhspd-file "latest-nhspd.db"})]
    (let [port (http/free-port)
          server (serve/make-server svc {:port port})]
      (.start server)
      (try
        (binding [*port* port] (f))
        (finally (.stop server))))))

(use-fixtures :once server-fixture)

(defn status [path]
  (:status (http/http-get *port* path "application/fhir+json")))

(defn fetch
  "Returns the parsed FHIR resource at path."
  [path]
  (let [{:keys [status body]} (http/http-get *port* path "application/fhir+json")]
    (is (= 200 status) path)
    (.parseResource (.newJsonParser ^FhirContext @fhir-context) ^String body)))

(defn search-names [query]
  (into #{} (map #(.getName ^Organization (.getResource %)))
        (.getEntry ^Bundle (fetch (str "/fhir/Organization?" query)))))

(deftest read-organisation
  (testing "by code, and by system and code, with the '|' encoded or not"
    (doseq [id ["7A4BV"
                "2.16.840.1.113883.2.1.3.2.4.18.48|7A4BV"
                "2.16.840.1.113883.2.1.3.2.4.18.48%7C7A4BV"
                "https%3A%2F%2Ffhir.nhs.uk%2FId%2Fods-organization%7C7A4BV"]]
      (is (= "UNIVERSITY HOSPITAL OF WALES"
             (.getName ^Organization (fetch (str "/fhir/Organization/" id)))))))
  (is (= 404 (status "/fhir/Organization/ZZZZZZ"))))

(deftest search
  (is (contains? (search-names "name=spire&address=cardiff") "SPIRE CARDIFF HOSPITAL"))
  (testing "without a criterion"
    (doseq [query ["" "name=" "name=%20"]]
      (is (= 404 (status (str "/fhir/Organization?" query))) query))))

(deftest turtle
  (let [{:keys [status body]} (http/http-get *port* "/fhir/Organization/7A4BV?_format=ttl" "*/*")]
    (is (= 200 status))
    (is (str/includes? body "UNIVERSITY HOSPITAL OF WALES"))))
