(ns jepsen.tuplesky.session-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen [checker :as checker]
                    [independent :as independent]]
            [jepsen.tuplesky.session :as session]))

(defn op
  "An operation on key `k` by `process`, from `start` to `end` seconds: its
  invocation and completion. `v` is what was written or read, and a
  credential that has `left` seconds when the operation begins is one of a
  session's own operations."
  [k process start end f v type & [{:keys [left error final?]}]]
  (let [in-session? (#{:session-write :session-read} f)
        base  (cond-> {:process process, :f f} final? (assoc :final? true))
        value #(independent/tuple k (if in-session? {:session {}, :value %} %))
        ns    #(long (* 1e9 %))]
    [(assoc base :type :invoke, :time (ns start)
                 :value (value (when (= f :session-write) v)))
     (cond-> (assoc base :type type, :time (ns end), :value (value v))
       in-session? (assoc :left [left (- left (- end start))])
       error       (assoc :error error))]))

(defn check [& ops]
  (checker/check (session/session-checker) {} (sort-by :time (apply concat ops)) {}))

(defn errors [& ops]
  (set (mapcat (comp keys :errors val) (:failures (apply check ops)))))

(def refused {:left 100, :error "session-not-open: bind: Stream(\"bind refused (code 2)\")"})

; Session 1 is revoked at 10 s, and session 2's credential ends at 20 s.
(def written (op 1 0 1 1.1 :session-write 1 :ok {:left 3600}))
(def revoked (op 1 1 9 10 :session-revoke nil :ok))
(def after   (op 1 0 11 11.1 :session-write 2 :info {:left 3590, :error "notadmitted"}))
(def final   (op 1 1 60 60.1 :read 1 :ok {:final? true}))
(def expired
  (concat (op 2 2 1 1.1 :session-write 3 :ok {:left 19})
          (op 2 2 22 22.1 :session-read nil :fail (assoc refused :left -2))
          (op 2 2 61 61.1 :read 3 :ok {:final? true})))

(deftest sessions-that-end
  (let [r (check written revoked after final expired)]
    (is (= true (:valid? r)))
    (is (= [2 1 1] ((juxt :sessions :revoked :expired) r)))
    (is (= {:ok 1} (:revocations r)))))

(deftest too-little-to-tell
  (testing "no session expired"
    (is (= :unknown (:valid? (check written revoked after final)))))
  (testing "no session was refused after its revocation"
    (is (= :unknown (:valid? (check written revoked final expired)))))
  (testing "a register that wasn't read at the end"
    (let [r (check written revoked after expired)]
      (is (= :unknown (:valid? r)))
      (is (= [1] (:no-final-read r))))))

(deftest work-after-a-revocation
  (is (= #{:after-revocation}
         (errors written revoked (op 1 0 11 11.1 :session-write 2 :ok {:left 100}))))
  (testing "one that began before it"
    (is (= #{} (errors written revoked (op 1 0 9.9 11 :session-write 2 :ok {:left 100})))))
  (testing "reads may be answered for a while"
    (let [r (check written revoked (op 1 0 15 15.1 :session-read 1 :ok {:left 100}))]
      (is (empty? (:failures r)))
      (is (= 5.0 (:longest-after-revocation r))))
    (doseq [start [15.5 17]]
      (is (= #{:after-revocation}
             (errors written revoked
                     (op 1 0 start 18 :session-read 1 :ok {:left 100}))))))
  (testing "a revocation that may not have happened"
    (is (= #{} (errors written (op 1 1 9 10 :session-revoke nil :info)
                       (op 1 0 11 11.1 :session-write 2 :ok {:left 100})
                       (op 1 0 12 12.1 :session-write 4 :info refused)))))
  (testing "one that a refusal shows had happened"
    (let [unsure (op 1 1 9 10 :session-revoke nil :info)
          told   (fn [left] (op 1 0 12 12.1 :session-write 4 :info (assoc refused :left left)))]
      (is (= #{:after-revocation}
             (errors written unsure (told 100) (op 1 1 13 13.1 :session-write 5 :ok {:left 99}))))
      (is (= #{} (errors written unsure (told 100) (op 1 1 13 13.1 :session-read 1 :ok {:left 99}))))
      (is (= #{:effect} (errors written unsure (told 100)
                                (op 1 1 13 13.1 :session-write 5 :info {:left 99, :error "timeout"})
                                (op 1 1 20 20.1 :read 5 :ok))))
      ; A voter may have taken this one for expired.
      (is (= #{} (errors written unsure (told 5)
                         (op 1 1 13 13.1 :session-write 5 :ok {:left 4})))))))

(deftest work-after-an-expiry
  (is (= #{:after-expiry} (errors (op 1 0 1 1.1 :session-read nil :ok {:left -1.5}))))
  (is (= #{} (errors (op 1 0 1 1.1 :session-read nil :ok {:left -0.5})))))

(deftest effects-after-the-end
  (is (= #{:effect} (errors written revoked after (op 1 1 20 20.1 :read 2 :ok))))
  (is (= #{:effect} (errors (op 1 0 1 1.1 :session-write 1 :info (assoc refused :left -2))
                            (op 1 1 2 2.1 :read 1 :ok))))
  (testing "a write that began before the revocation completed"
    (is (= #{} (errors written revoked
                       (op 1 0 9.5 11 :session-write 2 :info {:left 100, :error "timeout"})
                       (op 1 1 20 20.1 :read 2 :ok))))))

(deftest refused-early
  (is (= #{:refused-early} (errors (op 1 0 1 1.1 :session-write 1 :fail refused))))
  (testing "within the error that voters allow their clocks"
    (is (= #{} (errors (op 1 0 1 1.1 :session-write 1 :fail (assoc refused :left 5.5))))))
  (testing "a voter that can't decide yet"
    (is (= #{} (errors (op 1 0 1 1.1 :session-write 1 :fail
                           {:left 100, :error "bind: Stream(\"bind unavailable (code 2)\")"})))))
  (testing "before anyone asked to revoke it"
    (is (= #{:refused-early}
           (errors (op 1 0 1 1.1 :session-write 1 :fail refused) revoked)))
    (testing "though the refused write may take effect later"
      (is (= #{:refused-early}
             (errors (op 1 0 1 2 :session-write 1 :info {:left 3600, :error "notadmitted"})
                     revoked)))))
  (testing "while it was being revoked"
    (is (= #{} (errors written revoked (op 1 0 9.5 9.6 :session-write 2 :fail refused)))))
  (testing "a request to revoke that did nothing explains nothing"
    (is (= #{:refused-early}
           (errors (op 1 1 0 1 :session-revoke nil :fail)
                   (op 1 0 2 2.1 :session-write 1 :fail refused))))))

(deftest registers
  (testing "a value nobody wrote"
    (is (= #{:unwritten} (errors (op 1 1 1 1.1 :read 7 :ok)))))
  (testing "a write that failed"
    (is (= #{:unwritten} (errors (op 1 0 1 1.1 :session-write 1 :fail {:left 9, :error "timeout"})
                                 (op 1 1 2 2.1 :read 1 :ok)))))
  (testing "a value read before it was written"
    (is (= #{:unwritten} (errors (op 1 1 0 0.1 :read 1 :ok) written))))
  (testing "an acknowledged write that a later read missed"
    (is (= #{:stale} (errors written (op 1 1 2 2.1 :read nil :ok))))
    (is (= #{:stale} (errors written (op 1 0 2 2.1 :session-write 2 :ok {:left 100})
                             (op 1 1 3 3.1 :read 1 :ok)))))
  (testing "a write that got no answer, which an earlier read had found"
    (let [unsure (op 1 0 2 2.1 :session-write 2 :info {:left 100, :error "timeout"})]
      (is (= #{} (errors written unsure (op 1 1 3 3.1 :read 1 :ok) (op 1 1 4 4.1 :read 2 :ok))))
      (is (= #{:stale} (errors written unsure (op 1 1 3 3.1 :read 2 :ok)
                               (op 1 1 4 4.1 :read 1 :ok))))
      (is (= #{:stale} (errors unsure (op 1 1 3 3.1 :read 2 :ok) (op 1 1 4 4.1 :read nil :ok))))))
  (testing "a value that comes back"
    (let [beside (op 1 0 1.05 2 :session-write 2 :ok {:left 100})]
      (is (= #{} (errors written beside (op 1 1 3 3.1 :read 1 :ok) (op 1 1 4 4.1 :read 1 :ok))))
      (is (= #{:stale} (errors written beside (op 1 1 3 3.1 :read 1 :ok)
                               (op 1 1 4 4.1 :read 2 :ok) (op 1 1 5 5.1 :read 1 :ok))))))
  (testing "writes that overlap may go either way"
    (is (= #{} (errors written (op 1 0 1.05 2 :session-write 2 :ok {:left 100})
                       (op 1 1 3 3.1 :read 1 :ok))))))
