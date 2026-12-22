(ns com.eldrix.clods.http
  "A minimal HTTP client for testing the servers. It sends a path exactly as
  given, as some clients send characters that Java's own client refuses to."
  (:require [clojure.string :as str])
  (:import (java.net ServerSocket Socket)))

(defn free-port []
  (with-open [socket (ServerSocket. 0)]
    (.getLocalPort socket)))

(defn http-get
  "Returns a map of :status and :body. Throws if there is no response within 10
  seconds."
  [port path accept]
  (with-open [socket (doto (Socket. "localhost" (int port)) (.setSoTimeout 10000))]
    (doto (.getOutputStream socket)
      (.write (.getBytes (str "GET " path " HTTP/1.0\r\nHost: localhost\r\nAccept: " accept "\r\n\r\n")))
      (.flush))
    (let [[headers body] (str/split (slurp (.getInputStream socket)) #"\r\n\r\n" 2)]
      {:status (parse-long (second (str/split headers #" ")))
       :body   body})))
