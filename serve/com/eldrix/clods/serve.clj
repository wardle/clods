(ns com.eldrix.clods.serve
  "Provides a web service for organisational and geographic health and care data."
  (:gen-class)
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.tools.logging.readable :as log]
            [io.pedestal.connector :as conn]
            [io.pedestal.http.content-negotiation :as conneg]
            [io.pedestal.http.jetty :as jetty]
            [io.pedestal.http.ring-middlewares :as ring-middlewares]
            [io.pedestal.http.route :as route]
            [io.pedestal.http.secure-headers :as secure-headers]
            [io.pedestal.http.tracing :as tracing]
            [io.pedestal.service.interceptors :as interceptors]
            [com.eldrix.clods.core :as clods])
  (:import (java.time LocalDate)
           (java.time.format DateTimeFormatter)
           (org.eclipse.jetty.http UriCompliance)
           (org.eclipse.jetty.server HttpConfiguration)))

(defn response [status body & {:as headers}]
  {:status  status
   :body    body
   :headers headers})

(def ok (partial response 200))
(def bad-request (partial response 400))
(def not-found (partial response 404))

(def supported-types ["text/html" "application/edn" "application/json" "text/plain"])
(def content-neg-intc (conneg/negotiate-content supported-types))

(defn write-local-date [^LocalDate o ^Appendable out _options]
  (.append out \")
  (.append out (.format DateTimeFormatter/ISO_DATE o))
  (.append out \"))

(extend LocalDate json/JSONWriter {:-write write-local-date})

(defn transform-content
  [body content-type]
  (when body
    (case content-type
      "text/html" body
      "text/plain" body
      "application/edn" (pr-str body)
      "application/json" (json/write-str body))))

(defn accepted-type
  [context]
  (get-in context [:request :accept :field] "application/json"))

(defn coerce-to
  [response content-type]
  (-> response
      (update :body transform-content content-type)
      (assoc-in [:headers "Content-Type"] content-type)))

(def coerce-body
  {:name ::coerce-body
   :leave
         (fn [context]
           (if (get-in context [:response :headers "Content-Type"])
             context
             (update-in context [:response] coerce-to (accepted-type context))))})

(def entity-render
  "Interceptor to render an entity '(:result context)' into the response."
  {:name :entity-render
   :leave
         (fn [context]
           (if-let [item (:result context)]
             (assoc context :response (ok item))
             context))})

(def get-org
  {:name
   ::get-org
   :enter
   (fn [context]
     (let [svc (get-in context [:request ::service])
           org-id (get-in context [:request :path-params :org-id])
           org (when org-id (clods/fetch-org svc nil org-id))]
       (assoc context :result org)))})

;;  params   : Search parameters; a map containing:
;    |- :s             : search for name or address of organisation
;    |- :n             : search for name of organisation
;    |- :address       : search within address
;    |- :fuzzy         : fuzziness factor (0-2)
;    |- :only-active?  : only include active organisations (default, true)
;    |- :roles         : a string or vector of roles
;    |- :from-postcode : postcode
;    |- :from-lat      : WGS84 latitude
;    |- :from-long     ; WGS84 longitude
;    |- :range          :range
;    |- :limit      : limit on number of search results.
(defn search-criterion?
  "Do the query parameters limit which organisations match? Without a criterion,
  every organisation would be fetched, which takes minutes."
  [{:keys [s n name address roles primary-role from-postcode from-lat from-long]}]
  (boolean (or (some #(not (str/blank? %)) [s n name address roles primary-role from-postcode])
               (not (or (str/blank? from-lat) (str/blank? from-long))))))

(def search-org
  {:name
   ::search-org
   :enter
   (fn [context]
     (let [svc (get-in context [:request ::service])
           params (get-in context [:request :params])
           {:keys [name from-postcode from-lat from-long range]} params
           range-int (when range (Long/parseLong range))
           params' (cond-> params
                           name
                           (assoc :n name)

                           from-postcode
                           (assoc :from-location {:postcode from-postcode})

                           (and from-lat from-long)
                           (assoc :from-location {:lat (parse-double from-lat) :lon (parse-double from-long)})

                           range-int
                           (update-in [:from-location] assoc :range range-int))]
       (if (search-criterion? params)
         (assoc context :result (clods/search-org svc params'))
         (assoc context :response (bad-request "A search needs at least one of: s, n, name, address, roles, primary-role, from-postcode, or from-lat with from-long.")))))})

(def get-postcode
  {:name
   ::get-postcode
   :enter
   (fn [context]
     (let [svc (get-in context [:request ::service])
           pc (get-in context [:request :path-params :postcode])]
       (if-not pc
         context
         (assoc context :result (clods/fetch-postcode svc pc)))))})

(def common-interceptors [coerce-body content-neg-intc entity-render])
(def routes
  #{["/ods/v1/search" :get (conj common-interceptors search-org)]
    ["/ods/v1/organisation/:org-id" :get (conj common-interceptors get-org)]
    ["/ods/v1/postcode/:postcode" :get (conj common-interceptors get-postcode)]})

(defn inject-svc
  "A simple interceptor to inject clods service 'svc' into the context."
  [svc]
  {:name  ::inject-svc
   :enter (fn [context] (update context :request assoc ::service svc))})

(defn make-http-configuration
  "Pedestal's configuration, except that a path containing an encoded '/' or
  '%', or an unencoded character that ought to be encoded, reaches the routes,
  so that searching for free text such as 'N/A' is a 404 and not a 400."
  ^HttpConfiguration []
  (doto (HttpConfiguration.)
    (.setSendServerVersion false)
    (.setUriCompliance (UriCompliance/from "DEFAULT,AMBIGUOUS_PATH_SEPARATOR,AMBIGUOUS_PATH_ENCODING,ILLEGAL_PATH_CHARACTERS"))))

(defn make-connector
  "Create a connector serving 'svc' on 'port'. The interceptors are those of
  `conn/with-default-interceptors` without body-params, as no route reads a
  body and a malformed one would otherwise be an error rather than a 404."
  [svc port join?]
  (-> (conn/default-connector-map port)
      (assoc :join? join?)
      (conn/with-interceptors [(tracing/request-tracing-interceptor)
                               interceptors/log-request
                               interceptors/not-found
                               (ring-middlewares/content-type)
                               route/query-params
                               (secure-headers/secure-headers)])
      (conn/with-routes routes)
      (conn/with-interceptor (inject-svc svc))
      (assoc :container-options {:http-configuration (make-http-configuration)})
      (jetty/create-connector nil)))

(defn start-server
  ([svc port] (start-server svc port true))
  ([svc port join?]
   (conn/start! (make-connector svc port join?))))

;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;
;; For interactive development
(defonce server (atom nil))

(defn start-dev [svc port]
  (reset! server (start-server svc port false)))

(defn stop-dev []
  (conn/stop! @server))

(defn restart [svc port]
  (stop-dev)
  (start-dev svc port))

(defn -main [& args]
  (if-not (= 3 (count args))
    (println "Incorrect parameter. Usage: clj -M:serve <ods index path> <nhspd index path> <port>")
    (let [[ods-path nhspd-path port] args
          svc (clods/open-index {:f ods-path :nhspd-dir nhspd-path})
          port' (Integer/parseInt port)]
      (log/info "starting NHS ODS server" {:port port' :ods-index ods-path :nhspd-index nhspd-path})
      (start-server svc port'))))

(comment
  (do
    (require '[io.pedestal.connector.test])
    (defn test-request [verb url]
      (io.pedestal.connector.test/response-for @server verb url))
    (def ods (clods/open-index "/var/tmp/ods" "/var/tmp/nhspd")))
  (start-dev ods 8080)
  (restart ods 8080)
  (test-request :get "/ods/v1/organisation/rwmbv")
  (test-request :get "/ods/v1/postcode/cf14 4XW")
  (clods/fetch-org ods nil "W93036")
  (svc/get-general-practitioner st "G3315839"))