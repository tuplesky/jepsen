(ns jepsen.tuplesky.disk-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.tuplesky.disk :as disk]))

(deftest parse-spec
  (is (= {:at 60 :hold 30} (disk/parse-spec "60:30")))
  (is (nil? (disk/parse-spec "60")))
  (is (nil? (disk/parse-spec "0:30")))
  (is (nil? (disk/parse-spec "60:0")))
  (is (nil? (disk/parse-spec "a:b")))
  (is (nil? (disk/parse-spec nil))))

(deftest only-a-small-tmpfs-is-filled
  (is (nil? (disk/fillable "tmpfs" (* 2 1024 1024 1024))))
  (is (re-find #"not a tmpfs" (disk/fillable "overlayfs" (* 2 1024 1024 1024))))
  (is (re-find #"over" (disk/fillable "tmpfs" (inc disk/max-fill-bytes))))
  (is (re-find #"no size" (disk/fillable "tmpfs" 0))))

(deftest the-package-is-there-only-with-a-spec
  (is (nil? (disk/package nil)))
  (is (= #{:fill-disk :clear-disk}
         (:fs (first (:perf (disk/package {:at 60 :hold 30})))))))
