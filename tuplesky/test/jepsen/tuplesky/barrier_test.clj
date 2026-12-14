(ns jepsen.tuplesky.barrier-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.nemesis]
            [jepsen.tuplesky.barrier :as b]
            [jepsen.tuplesky.db :as db]))

(deftest parse-sample-reads-the-count-and-the-position
  (is (= {:lines 30 :executed 2643}
         (b/parse-sample (str "30 \"intake_index\":{\"entries\":0,\"bytes\":0,"
                              "\"executed\":2643,\"executed_bytes\":79290}\n"))))
  ; The process's own count is not the position: n3 of run 44174798654,
  ; restarted late, had executed 39 commands itself and kept 2643 rows,
  ; as every other voter did.
  (is (= {:lines 36 :executed 2643}
         (b/parse-sample (str "36 \"cost\":{\"Observed\":{\"executed\":39,"
                              "\"intake_index\":{\"entries\":0,\"bytes\":0,"
                              "\"executed\":2643,\"executed_bytes\":79290}\n"))))
  ; executed_bytes alone is not the count.
  (is (= {:lines 1 :executed nil}
         (b/parse-sample "1 \"intake_index\":{\"executed_bytes\":79290}")))
  ; No metrics line yet, or no log.
  (is (= {:lines 0 :executed nil} (b/parse-sample "0 ")))
  (is (= {:lines 0 :executed nil} (b/parse-sample "")))
  (is (= {:lines 0 :executed nil} (b/parse-sample nil))))

(def nodes ["n1" "n2" "n3"])

(defn fold [state & rounds]
  (reduce b/step state rounds))

(deftest only-a-line-after-the-start-counts
  (let [s0 {:base {"n1" 5 "n2" 5 "n3" 5}}
        ; n3's line is the one it printed before the barrier: stale.
        s  (fold s0 {"n1" {:lines 6 :executed 100}
                     "n2" {:lines 6 :executed 100}
                     "n3" {:lines 5 :executed 100}})]
    (is (= 100 (:target s)))
    (is (not (b/caught-up? s nodes)))
    (is (b/caught-up? (fold s {"n3" {:lines 6 :executed 100}}) nodes))))

(deftest a-voter-behind-the-highest-position-holds-the-barrier
  (let [s (fold {:base {}}
                {"n1" {:lines 1 :executed 100}
                 "n2" {:lines 1 :executed 100}
                 "n3" {:lines 1 :executed 40}})]
    (is (not (b/caught-up? s nodes)))
    (is (= {"n1" {:executed 100 :gap 0 :running true}
            "n2" {:executed 100 :gap 0 :running true}
            "n3" {:executed 40 :gap 60 :running false}}
           (b/verdict s nodes #{"n1" "n2"})))
    ; It catches up on a later line.
    (is (b/caught-up? (fold s {"n3" {:lines 2 :executed 100}}) nodes))))

(deftest no-fresh-line-at-all-is-behind
  (let [s (fold {:base {"n1" 3 "n2" 3 "n3" 3}}
                {"n1" {:lines 3 :executed 9} "n2" {:lines 3 :executed 9} "n3" {:lines 3 :executed 9}})]
    (is (nil? (:target s)))
    (is (not (b/caught-up? s nodes)))
    (is (= {:executed nil :gap nil :running false}
           (get (b/verdict s nodes #{}) "n3")))))

(deftest render-writes-a-result-line-and-a-line-a-voter
  (is (= (str "result=behind bound_s=60 waited_s=60.2 target=100\n"
              "node=n1 executed=100 gap=0 fresh=yes running=yes\n"
              "node=n2 executed=- gap=- fresh=no running=no\n")
         (b/render {:bound-s 60 :waited-s 60.21 :result :behind :target 100}
                   (sorted-map "n1" {:executed 100 :gap 0 :running true}
                               "n2" {:executed nil :gap nil :running false})))))

(deftest lag-package-only-when-asked
  (is (nil? (b/lag-package 0)))
  (is (nil? (b/lag-package nil)))
  (is (= #{:lag-kill :lag-start-cut :lag-heal}
         (jepsen.nemesis/fs (:nemesis (b/lag-package 10))))))

(deftest a-wiped-voter-is-listed-but-holds-nothing
  ; n1 was wiped (--wipe-leader): the barrier waits for n2 and n3 alone,
  ; and lists n1 as wiped.
  (let [s (fold {:base {}}
                {"n2" {:lines 1 :executed 100}
                 "n3" {:lines 1 :executed 100}})]
    (is (b/caught-up? s ["n2" "n3"]))
    (is (not (b/caught-up? s nodes)))
    (is (= {"n1" {:executed nil :gap nil :running false :wiped true}
            "n2" {:executed 100 :gap 0 :running true}
            "n3" {:executed 100 :gap 0 :running true}}
           (b/verdict s nodes #{"n2" "n3"} #{"n1"})))
    (is (= (str "result=caught-up bound_s=60 waited_s=2.0 target=100\n"
                "node=n1 executed=- gap=- fresh=no running=no wiped=yes\n"
                "node=n2 executed=100 gap=0 fresh=yes running=yes\n"
                "node=n3 executed=100 gap=0 fresh=yes running=yes\n")
           (b/render {:bound-s 60 :waited-s 2.0 :result :caught-up :target 100}
                     (b/verdict s nodes #{"n2" "n3"} #{"n1"}))))))

(deftest wipe-package-only-when-asked
  (is (nil? (b/wipe-package 0)))
  (is (nil? (b/wipe-package nil)))
  (is (= #{:wipe-leader}
         (jepsen.nemesis/fs (:nemesis (b/wipe-package 60))))))

(deftest the-wipe-takes-only-a-leader-a-log-names
  ; No voter's log names a ballot it led: the cell wipes nothing (never
  ; primaries' random voter), and the run has no wiped voter to show.
  (with-redefs [db/led-node (constantly nil)]
    (let [wiped (atom #{})
          op    (jepsen.nemesis/invoke! (b/->WipeLeader) {:db {:wiped wiped}}
                                        {:type :info :f :wipe-leader})]
      (is (nil? (b/wipe-target {})))
      (is (= :no-leader-named (:value op)))
      (is (= #{} @wiped))))
  (with-redefs [db/led-node (constantly "n3")]
    (is (= "n3" (b/wipe-target {})))))
