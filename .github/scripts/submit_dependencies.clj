#!/usr/bin/env bb

(ns submit-dependencies
  "Submits the dependencies of the library, and of its optional servers, to
  GitHub's dependency graph, so that Dependabot raises alerts for them. GitHub
  does not read deps.edn.

    bb .github/scripts/submit_dependencies.clj            print a summary; send nothing
    bb .github/scripts/submit_dependencies.clj --submit   send the snapshot

  Only submit from the GitHub workflow: a snapshot names the commit it
  describes, and is resolved from the files checked out."
  (:require [babashka.process :as p]
            [cheshire.core :as json]
            [clojure.edn :as edn]
            [clojure.string :as str])
  (:import (java.time Instant)
           (java.time.temporal ChronoUnit)))

(def manifests
  "Name of each manifest, and the deps.edn aliases that it uses."
  {"library"        []
   "http-server"    [:serve]
   "fhir-r4-server" [:fhir-r4]})

(defn output [opts & args]
  (str/trim (:out (apply p/shell (assoc opts :out :string) args))))

(defn resolved-libs
  "Map of library to its resolved coordinate. -Srepro leaves out the user's own
  ~/.clojure/deps.edn."
  [aliases]
  (edn/read-string (output {} "clojure" "-Srepro" "-X:deps" "list" ":format" ":edn" ":aliases" (pr-str aliases))))

(defn package-url
  "A library symbol may carry a Maven classifier: group/artifact$classifier."
  [lib {:mvn/keys [version]}]
  (let [[artifact classifier] (str/split (name lib) #"\$")]
    (cond-> (str "pkg:maven/" (namespace lib) "/" artifact "@" version)
      classifier (str "?classifier=" classifier))))

(defn manifest
  "Only Maven libraries are included: advisories do not cover git dependencies."
  [manifest-name libs]
  (let [maven    (into {} (filter (comp :mvn/version val)) libs)
        children (reduce-kv (fn [m lib {:keys [dependents]}]
                              (reduce #(update %1 %2 (fnil conj []) lib) m dependents))
                            {} maven)
        url      #(package-url % (maven %))]
    {:name     manifest-name
     :file     {:source_location "deps.edn"}
     :resolved (into (sorted-map)
                     (map (fn [[lib {:keys [dependents]}]]
                            [(str lib)
                             {:package_url  (url lib)
                              :relationship (if (empty? dependents) "direct" "indirect")
                              :scope        "runtime"
                              :dependencies (sort (map url (children lib)))}]))
                     maven)}))

(defn create-snapshot
  "One snapshot holds every manifest. GitHub replaces the previous snapshot that
  has the same correlator and detector, so anything left out would have its
  alerts closed. Resolves one manifest at a time: on a new machine, concurrent
  clojure processes collide creating ~/.config/clojure."
  []
  (let [scanned (str (.truncatedTo (Instant/now) ChronoUnit/SECONDS))]
    {:version   0
     :sha       (output {} "git" "rev-parse" "HEAD")
     :ref       "refs/heads/main"
     :job       {:correlator "clods-dependencies" :id scanned}
     :detector  {:name    "clods-submit-dependencies"
                 :version "1.0.0"
                 :url     "https://github.com/wardle/clods"}
     :scanned   scanned
     :manifests (reduce-kv (fn [m manifest-name aliases]
                             (assoc m manifest-name (manifest manifest-name (resolved-libs aliases))))
                           (sorted-map) manifests)}))

(defn print-summary [{:keys [sha manifests]}]
  (println "Commit" sha)
  (doseq [[manifest-name {:keys [resolved]}] manifests
          :let [{:strs [direct indirect]} (frequencies (map :relationship (vals resolved)))]]
    (println (format "%-16s %4d libraries (%d direct, %d indirect)"
                     manifest-name (count resolved) (or direct 0) (or indirect 0)))))

(defn submit [snapshot]
  (println (output {:in (json/generate-string snapshot)}
                   "gh" "api" "--method" "POST" "repos/wardle/clods/dependency-graph/snapshots" "--input" "-")))

(let [snapshot (create-snapshot)]
  (print-summary snapshot)
  (when (= ["--submit"] *command-line-args*)
    (submit snapshot)))
