(ns jepsen.tuplesky.lease-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen [checker :as checker]
                    [independent :as independent]]
            [jepsen.tuplesky.lease :as lease]))

(defn op
  "An operation on lease 1 by `process`, from `start` to `end` seconds: its
  invocation and completion."
  [process start end f in type out & [more]]
  (let [base (merge {:process process, :f f} more)
        ns   #(long (* 1e9 %))]
    [(assoc base :type :invoke, :time (ns start), :value (independent/tuple 1 in))
     (merge base {:type type, :time (ns end)
                  :value (independent/tuple 1 (if (= :ok type) out in))}
            (when (not= :ok type) {:error out}))]))

(defn history [& ops] (sort-by :time (apply concat ops)))

(def granted  (op 0 0 0.1 :lease-grant 5 :ok 5))
(def attached (op 0 1 1.1 :lease-attach [3 7] :ok [3 7]))
(def renewed  (op 1 2 2.1 :lease-renew nil :ok 1))
(def expired  (op 0 8 8.1 :lease-ttl nil :fail "lease-not-found"))
(def final    (op 1 60 60.1 :lease-ttl nil :fail "lease-not-found" {:final? true}))

(defn check [& ops]
  (checker/check (lease/lease-checker) {} (apply history ops) {}))

(defn errors [& ops]
  (set (keys (:errors (get (:failures (apply check ops)) 1)))))

(deftest a-lease-that-expires
  (let [r (check granted attached renewed
                 (op 0 3 3.1 :lease-read 3 :ok [7 7 7])
                 (op 0 4 4.1 :lease-ttl nil :ok {:renewals 1, :keys 3})
                 expired
                 (op 1 9 9.1 :lease-read 3 :ok [nil nil nil])
                 final)]
    (is (true? (:valid? r)))
    (is (= [1 0 1] ((juxt :leases :revoked :expired) r)))
    ; From the renewal's invocation to the read that found no lease.
    (is (< 6.0 (:max (:expired-after r)) 6.2))))

(deftest an-ending-is-for-good
  (is (= #{:resurrected} (errors granted attached renewed expired
                                 (op 1 9 9.1 :lease-ttl nil :ok {:renewals 1, :keys 3})
                                 final)))
  (testing "but one that overlaps the ending may have come first"
    (is (= #{} (errors granted attached renewed expired
                       (op 1 8.05 9 :lease-ttl nil :ok {:renewals 1, :keys 3})
                       final)))))

(deftest a-lease-lasts-its-ttl
  (let [soon (op 0 6 6.9 :lease-ttl nil :fail "lease-not-found")]
    (is (= #{:early} (errors granted attached renewed soon final)))
    (is (= #{:early} (errors granted attached renewed
                             (op 0 6 6.9 :lease-read 3 :ok [nil nil nil]) final)))
    (testing "from the last renewal that is known to have happened"
      (is (= #{} (errors granted attached (op 1 2 2.1 :lease-renew nil :info "timeout")
                         soon final))))
    (testing "unless a revocation may have ended it"
      (is (= #{} (errors granted attached renewed
                         (op 2 5 5.5 :lease-revoke nil :info "timeout") soon final)))
      (is (= #{:early} (errors granted attached renewed
                               (op 2 5 5.5 :lease-revoke nil :fail "not-submitted")
                               soon final))))))

(deftest a-lease-that-was-never-granted-shows-no-ending
  (let [r (check (op 0 0 0.1 :lease-grant 5 :info "timeout")
                 (op 1 1 1.1 :lease-ttl nil :fail "lease-not-found") final)]
    (is (empty? (:failures r)))
    ; Nothing expired, so the test shows nothing about TTLs.
    (is (= :unknown (:valid? r)))))

(deftest a-snapshot-has-all-the-keys-or-none
  (is (= #{:torn} (errors granted attached renewed
                          (op 0 3 3.1 :lease-read 3 :ok [7 nil 7]) expired final)))
  (is (= #{:unwritten} (errors granted attached renewed
                               (op 0 3 3.1 :lease-read 3 :ok [8 8 8]) expired final))))

(deftest each-renewal-is-one-step
  (is (= #{:renewals} (errors granted attached renewed
                              (op 0 3 3.1 :lease-renew nil :ok 1) expired
                              (op 0 9 9.1 :lease-ttl nil :fail "lease-not-found") final)))
  (testing "a retry that counted twice"
    (is (= #{:renewals} (errors granted attached renewed
                                (op 0 3 3.1 :lease-ttl nil :ok {:renewals 2, :keys 3})
                                expired final))))
  (testing "one that went unanswered may count"
    (is (= #{} (errors granted attached renewed
                       (op 2 2.5 2.9 :lease-renew nil :info "timeout")
                       (op 0 3 3.1 :lease-ttl nil :ok {:renewals 2, :keys 3})
                       expired final))))
  (testing "a report older than one before it"
    (is (= #{:renewals} (errors granted attached renewed
                                (op 0 3 3.1 :lease-ttl nil :ok {:renewals 0, :keys 3})
                                expired final)))))

(deftest a-revocation-takes-every-key
  (let [revoked (op 0 3 3.1 :lease-revoke nil :ok 3)]
    (is (= #{} (errors granted attached renewed revoked final)))
    (is (= #{:attached} (errors granted attached renewed
                                (op 0 3 3.1 :lease-revoke nil :ok 0) final)))
    (is (= #{:resurrected :revoked-twice :attached}
           (errors granted attached renewed revoked
                   (op 1 4 4.1 :lease-revoke nil :ok 2) final)))))

(deftest a-lease-ends-in-the-end
  (is (= #{:outlived} (errors granted attached renewed
                              (op 1 60 60.1 :lease-ttl nil :ok {:renewals 1, :keys 3}
                                  {:final? true}))))
  (testing "a lease no final read reached is not known to have"
    (let [r (check granted attached renewed expired
                   (op 1 60 60.1 :lease-ttl nil :fail "timeout" {:final? true}))]
      (is (= [:unknown [1]] ((juxt :valid? :no-final-read) r))))))

(deftest final-reads-cover-every-lease
  (let [ops (lease/final-reads 5 7)]
    (is (= #{5 6 7} (set (map (comp first :value) ops))))
    (is (= #{:lease-ttl :lease-read} (set (map :f ops))))
    (is (every? :final? ops)))
  (is (empty? (lease/final-reads 5 4))))
