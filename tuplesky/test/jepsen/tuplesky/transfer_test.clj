(ns jepsen.tuplesky.transfer-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.independent :as independent]
            [jepsen.nemesis]
            [jepsen.tuplesky.transfer :as t]))

(def root-a (apply str (repeat 64 "a")))
(def root-b (apply str (repeat 64 "b")))

(defn answer [position root] {:position position :revision 7 :root root})

(deftest parse-digest-reads-an-answer-a-refusal-and-an-old-build
  (is (= (answer 120 root-a)
         (t/parse-digest [0 (str "position 120 revision 7 floor 0 lease-authority 1 rows 40 root "
                                 root-a "\n")])))
  ; A pair's base: its coordctl, or its coordd, doesn't know the request.
  (is (= {:unsupported true}
         (t/parse-digest [2 "error: unrecognized subcommand 'state'"])))
  (is (= {:unsupported true}
         (t/parse-digest [1 "refused: expected `feature activate <name>` or `feature status`"])))
  ; A voter that is there and doesn't say is an error, not an old build.
  (is (= {:error "cannot reach the node at /opt/tuplesky/n1/admin.sock"}
         (t/parse-digest [2 "cannot reach the node at /opt/tuplesky/n1/admin.sock"])))
  (is (= {:error "exit 124"} (t/parse-digest [124 ""])))
  ; So is a coordctl the build has and the node lost.
  (is (= {:error "timeout: failed to run command '/opt/tuplesky/coordctl'"}
         (t/parse-digest [127 "timeout: failed to run command '/opt/tuplesky/coordctl'"])))
  (is (= {:error "exit 0"} (t/parse-digest [0 nil]))))

(def nodes ["n1" "n2" "n3"])

(defn fold [& rounds] (reduce t/step {} rounds))

(deftest voters-agree-only-at-one-position-with-one-root
  (is (= :agree (t/verdict (fold {"n1" (answer 9 root-a) "n2" (answer 9 root-a) "n3" (answer 9 root-a)})
                           nodes)))
  (testing "a voter at another position is asked again, whatever its root"
    (let [s (fold {"n1" (answer 9 root-a) "n2" (answer 9 root-a) "n3" (answer 8 root-b)})]
      (is (= :apart (t/verdict s nodes)))
      (is (= :agree (t/verdict (t/step s {"n1" (answer 9 root-a) "n2" (answer 9 root-a)
                                          "n3" (answer 9 root-a)})
                               nodes)))))
  (testing "a voter that doesn't answer agrees with nobody"
    (is (= :apart (t/verdict (fold {"n1" (answer 9 root-a) "n2" (answer 9 root-a)
                                    "n3" {:error "exit 124"}})
                             nodes))))
  (testing "no voter at all is not agreement"
    (is (= :apart (t/verdict {} [])))))

(deftest two-roots-at-one-position-differ-in-any-round
  (is (= :differ (t/verdict (fold {"n1" (answer 9 root-a) "n2" (answer 9 root-b) "n3" (answer 9 root-a)})
                            nodes)))
  ; n3 passed position 9 a round after n1 did, and the last round agrees.
  (let [s (fold {"n1" (answer 9 root-a) "n2" (answer 9 root-a) "n3" (answer 8 root-a)}
                {"n1" (answer 10 root-a) "n2" (answer 10 root-a) "n3" (answer 9 root-b)}
                {"n1" (answer 10 root-a) "n2" (answer 10 root-a) "n3" (answer 10 root-a)})]
    (is (= :differ (t/verdict s nodes)))
    (is (= {9 {root-a #{"n1" "n2"} root-b #{"n3"}}} (t/differing s)))
    (is (str/ends-with? (t/render-digests {:at :barrier :result :differ :bound-s 60 :waited-s 2.0} s nodes)
                        (str "differs_at=9 root=" root-a " voters=n1,n2\n"
                             "differs_at=9 root=" root-b " voters=n3\n")))))

(deftest a-build-without-digests-is-unsupported
  (is (= :unsupported (t/verdict (fold (zipmap nodes (repeat {:unsupported true}))) nodes)))
  (testing "a build without coordctl has no way to ask"
    (is (= {:unsupported true} (t/digest! {:bin-dir "/nonexistent"} "n1"))))
  (testing "one voter that says so doesn't excuse the others"
    (is (= :apart (t/verdict (fold {"n1" {:unsupported true} "n2" (answer 9 root-a) "n3" (answer 9 root-a)})
                             nodes)))
    (is (= :apart (t/verdict (fold {"n1" {:unsupported true} "n2" {:unsupported true} "n3" {:error "exit 124"}})
                             nodes)))
    (is (= :differ (t/verdict (fold {"n1" {:unsupported true} "n2" (answer 9 root-a) "n3" (answer 9 root-b)})
                              nodes)))))

(deftest render-digests-writes-a-result-line-and-a-line-a-voter
  (is (= (str "result=apart at=transfer bound_s=60 waited_s=60.3 leader=n3\n"
              "node=n1 position=9 revision=7 root=" root-a "\n"
              "node=n2 position=- revision=- root=- why=exit_124\n"
              "node=n3 position=- revision=- root=- why=not-asked\n")
         (t/render-digests {:at :transfer :result :apart :bound-s 60 :waited-s 60.31 :leader "n3"}
                           (fold {"n1" (answer 9 root-a) "n2" {:error "exit 124"}})
                           nodes))))

(deftest parse-recovery-reads-boots-start-and-catch-ups
  (is (= {:boots 3 :started 1766.5 :caught-up 2} (t/parse-recovery "3 1766.500000 2\n")))
  (is (= {:boots 0 :started 0.0 :caught-up 0} (t/parse-recovery nil))))

(deftest the-last-recovered-voter-leads-next
  (let [r (fn [boots started caught-up] {:boots boots :started started :caught-up caught-up})]
    (testing "the one restarted last, whoever caught up most"
      (is (= {:node "n3" :why :restarted-last}
             (t/last-recovered {"n1" (r 1 10.0 9) "n2" (r 2 50.0 1) "n3" (r 2 60.0 0)} "n1"))))
    (testing "never the present leader, though it restarted last"
      (is (= {:node "n2" :why :restarted-last}
             (t/last-recovered {"n1" (r 1 10.0 0) "n2" (r 2 50.0 0) "n3" (r 2 60.0 0)} "n3"))))
    (testing "without a restart, the one that caught up from a peer"
      (is (= {:node "n2" :why :caught-up}
             (t/last-recovered {"n1" (r 1 10.0 0) "n2" (r 1 10.0 2) "n3" (r 1 11.0 0)} "n1"))))
    (testing "with nobody recovered, any other"
      (is (= {:node "n2" :why :none-recovered}
             (t/last-recovered {"n1" (r 1 10.0 0) "n2" (r 1 10.0 0) "n3" (r 1 11.0 0)} "n1"))))
    (is (nil? (t/last-recovered {"n1" (r 1 10.0 0)} "n1")))))

(deftest render-transfer-writes-one-line
  (is (= (str "result=moved target=n3 why=restarted-last from=n1 ballot_before=4 ballot_after=6 "
              "waited_s=1.2\n")
         (t/render-transfer {:result :moved :target "n3" :why :restarted-last :from "n1"
                             :before 4 :after 6 :waited-s 1.21}))))

(deftest fresh-keys-shifts-every-key-and-nothing-else
  (is (= {:f :txn :value [[:r (+ t/key-offset 3) nil] [:append (+ t/key-offset 4) 7]]}
         (t/fresh-keys {:f :txn :value [[:r 3 nil] [:append 4 7]]})))
  (let [{:keys [value]} (t/fresh-keys {:f :cas :value (independent/tuple 2 [1 4])})]
    (is (independent/tuple? value))
    (is (= [(+ t/key-offset 2) [1 4]] [(key value) (val value)]))))

(defn nem [f value] {:process :nemesis :type :info :f f :value value})
(defn cl [type] {:process 3 :type type :f :read :value nil})

(def led
  "The ballots led by the end of `passing`: n1's before the transfer, n3's
  from it."
  {"n1" 2 "n3" 3})

(def passing
  [(cl :invoke) (cl :ok)
   (nem :digests :barrier) (nem :digests {:at :barrier :result :agree})
   (nem :transfer nil) (nem :transfer {:result :moved :target "n3" :from "n1" :before 2 :after 3})
   (cl :invoke) (cl :ok) (cl :invoke) (cl :info)
   (nem :digests :transfer) (nem :digests {:at :transfer :result :agree :led led})])

(deftest judge-passes-a-moved-lead-that-served-and-one-state
  (let [j (t/judge passing)]
    (is (:valid? j))
    ; Only what ended after the transfer counts.
    (is (= {:ok 1 :info 1} (:after j)))))

(deftest judge-fails-on-each-finding
  (let [with (fn [i op] (:errors (t/judge (assoc passing i op))))]
    (is (= [:states-differ] (with 3 (nem :digests {:at :barrier :result :differ}))))
    (is (= [:states-differ] (with 11 (nem :digests {:at :transfer :result :differ :led led}))))
    (is (= [:voters-apart] (with 11 (nem :digests {:at :transfer :result :apart :led led}))))
    (is (= [:leadership-not-moved] (with 5 (nem :transfer {:result :not-moved}))))
    (is (= [:nothing-served-after-the-transfer] (with 7 (cl :fail))))))

(deftest parse-led-tells-a-log-without-ballots-from-one-not-read
  (is (= 11 (t/parse-led "this voter leads ballot 9\nthis voter leads ballot 11\nthis voter leads ballot 2\nexit=0")))
  (is (= :none (t/parse-led "exit=1")))
  (is (= :unread (t/parse-led "grep: /opt/tuplesky/n2/coordd.log: Permission denied\nexit=2")))
  (is (= :unread (t/parse-led "")))
  ; What `meh` gives for a node that threw.
  (is (= :unread (t/parse-led (Exception. "no session")))))

(deftest all-led-says-nothing-without-every-log
  (is (= {"n1" 2 "n3" 3} (t/all-led {"n1" 2 "n2" :none "n3" 3})))
  (is (= {} (t/all-led {"n1" :none})))
  (is (nil? (t/all-led {"n1" 2 "n2" :unread "n3" 3}))))

(deftest judge-fails-a-lead-that-went-on-to-another-voter
  (let [end    (fn [led] (assoc passing 11 (nem :digests {:at :transfer :result :agree :led led})))
        judged (fn [led] (select-keys (t/judge (end led)) [:valid? :errors :taken-by]))]
    (testing "n3 wins ballot 3 and n2 ballot 4 before the first operation, which succeeds, and all agree"
      (is (= {:valid? false :errors [:lead-not-kept] :taken-by {:node "n2" :ballot 4}}
             (judged {"n1" 2 "n2" 4 "n3" 3}))))
    (testing "the voter it was taken from takes it back"
      (is (= {:node "n1" :ballot 4} (:taken-by (judged {"n1" 4 "n3" 3})))))
    (testing "n3 leads again after another did: who served is still unknown"
      (is (= {:node "n2" :ballot 4} (:taken-by (judged {"n2" 4 "n3" 5})))))
    (testing "n3 campaigning again itself, with nobody between, is still n3"
      (is (= {:valid? true :errors [] :taken-by nil} (judged {"n1" 2 "n3" 4}))))
    (testing "n5 wins ballot 3 too, which its larger id orders after n3's"
      (is (= {:valid? false :errors [:lead-not-kept] :taken-by {:node "n5" :ballot 3}}
             (judged {"n1" 2 "n3" 3 "n5" 3}))))
    (testing "the log of the voter that took it could not be read"
      (is (= {:valid? false :errors [:check-did-not-run] :taken-by nil}
             (judged (t/all-led {"n1" 2 "n2" :unread "n3" 3})))))
    (testing "nobody read who led at the end"
      (is (= [:check-did-not-run] (:errors (judged nil)))))))

(deftest judge-fails-a-check-that-was-asked-for-and-gave-no-result
  ; The interpreter completes an op whose nemesis threw with the request's
  ; own value, and an :error.
  (let [with (fn [i op] (:errors (t/judge (assoc passing i op))))]
    (is (= [:check-did-not-run]
           (with 3 (assoc (nem :digests :barrier) :error "indeterminate: no session"))))
    (is (= [:check-did-not-run]
           (with 5 (assoc (nem :transfer nil) :error "indeterminate: no session"))))
    (is (= [:check-did-not-run]
           (with 11 (assoc (nem :digests :transfer) :error "indeterminate: no session"))))))

(deftest judge-passes-what-it-cannot-judge
  (testing "a run that never reached its end"
    (is (:valid? (t/judge [(cl :invoke) (cl :ok)]))))
  (testing "a build without the digest request, such as a pair's base"
    (is (:valid? (t/judge (assoc passing
                                 3 (nem :digests {:at :barrier :result :unsupported})
                                 11 (nem :digests {:at :transfer :result :unsupported :led led})))))))

(deftest package-only-with-a-barrier
  (is (nil? (t/package 0)))
  (is (nil? (t/package nil)))
  (is (= #{:digests :transfer} (jepsen.nemesis/fs (:nemesis (t/package 60))))))
