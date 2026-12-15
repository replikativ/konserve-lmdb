(ns backward-test
  "Cross-release persistence fixture; loaded only by the compatibility script."
  (:require [konserve.core :as konserve]
            [konserve-lmdb.store :as store]))

(defn- store-path []
  (str (System/getenv "BACK_COMPAT_ROOT") "/store"))

(defn write [_]
  (let [db (store/connect-store (store-path) :navigable? true)]
    (try
      (konserve/assoc db :document
                      {:name "Ada" :address {:city "Berlin"} :tags #{:old :durable}}
                      {:sync? true})
      (konserve/multi-assoc db
                            {[:user 1] {:score 10}
                             [:user 2] {:score 20}
                             [:user 3] {:score 30}}
                            {:sync? true})
      (konserve/assoc db :removed "gone" {:sync? true})
      (konserve/dissoc db :removed {:sync? true})
      (finally
        (store/release-store db)))))

(defn verify [_]
  (let [db (store/connect-store (store-path) :navigable? true)]
    (try
      (assert (= {:name "Ada" :address {:city "Berlin"}
                  :tags #{:old :durable}}
                 (konserve/get db :document nil {:sync? true})))
      (assert (nil? (konserve/get db :removed nil {:sync? true})))
      (assert (= [[:user 1] [:user 2] [:user 3]]
                 (vec (store/scan-keys db {:prefix [:user]}))))
      (konserve/update-in db [[:user 2] :score] inc {:sync? true})
      (konserve/assoc db [:user 4] {:score 40} {:sync? true})
      (finally
        (store/release-store db))))
  (let [db (store/connect-store (store-path) :navigable? true)]
    (try
      (assert (= 21 (konserve/get-in db [[:user 2] :score] nil {:sync? true})))
      (assert (= 40 (konserve/get-in db [[:user 4] :score] nil {:sync? true})))
      (finally
        (store/release-store db)))))
