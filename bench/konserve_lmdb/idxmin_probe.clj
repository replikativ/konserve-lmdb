(ns konserve-lmdb.idxmin-probe
  "Does `:index-min` decide whether the index can help projection at all?

  The benchmark document's deep path walks maps of 5, 2 and 2 entries, while
  the bulk of the blob is a large `:events` vector the path never enters. At
  `:index-min 16` none of the maps on the path earns a node, so the index is
  opened per blob and answers nothing."
  (:require [konserve-lmdb.store :as s] [konserve.core :as k])
  (:import [java.io File]))

(defn- tmp [] (str "/tmp/idxmin-" (System/nanoTime)))
(defn- rm [^File d] (when (.exists d) (doseq [^File f (.listFiles d)] (.delete f)) (.delete d)))

(defn- doc [i pad]
  {:id i :name (str "user-" i)
   :profile {:address {:city "berlin" :zip "10115"} :prefs {:theme :dark :lang "en"}}
   :score 1.0
   :events (vec (repeatedly pad #(hash-map :t 1 :path "/p/1" :kind "click")))})

(defn- ms [reps f] (dotimes [_ 2] (f))
  (let [t0 (System/nanoTime)] (dotimes [_ reps] (f))
       (/ (- (System/nanoTime) t0) 1e6 reps)))

(defn -main [& _]
  (println)
  (println (format "%-28s %10s %12s" "config" "blob B" "deep prj ms"))
  (doseq [[label opts]
          [["no index (navigable)"   {:navigable? true}]
           ["index 16, min 16 (dflt)" {:index 16 :index-min 16}]
           ["index 16, min 4"        {:index 16 :index-min 4}]
           ["index 16, min 2"        {:index 16 :index-min 2}]
           ["index 1,  min 2"        {:index 1 :index-min 2}]]]
    (let [p (tmp)
          store (apply s/connect-store p (mapcat identity opts))]
      (try
        (dotimes [i 400] (k/assoc store (str "u" i) (doc i 60) {:sync? true}))
        (let [blob (alength ^bytes (#'s/current-value-bytes store "u0"))
              t (ms 15 #(count (into [] (s/project store {:prefix ["u"]}
                                                   [:profile :address :city]))))]
          (println (format "%-28s %10d %12.2f" label blob t)))
        (finally (s/release-store store) (rm (File. p))))))
  (shutdown-agents))
