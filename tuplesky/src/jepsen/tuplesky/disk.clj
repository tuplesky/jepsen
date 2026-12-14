(ns jepsen.tuplesky.disk
  "The disk-full cell (--fill-disk): partway into the workload, the
  filesystem under the voter leading the highest ballot is filled until a
  write fails with ENOSPC. HOLD seconds later the fill is deleted and the
  voter restarted, as an operator would clean up and restart it. The
  barrier at the end holds that voter with the others to the highest
  executed position, so it must have come back from its journal and
  caught up.

  The fill takes only a small tmpfs: the store's filesystem must be a
  tmpfs no larger than max-fill-bytes (docker/up.sh --tmpfs
  /opt:rw,exec,size=2g), so it never fills the host's disk under the
  other voters and the control node. On any other filesystem the fill is
  refused and the operation says why."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [db :as jdb]
                    [nemesis :as n]
                    [util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.tuplesky.db :as db]))

(def max-fill-bytes
  "The largest filesystem the cell fills: 8 GiB."
  (* 8 1024 1024 1024))

(defn parse-spec
  "SECS:HOLD as {:at SECS :hold HOLD}, both positive whole seconds; nil
  for anything else."
  [s]
  (when-let [[_ at hold] (re-matches #"(\d+):(\d+)" (str s))]
    (let [at (parse-long at) hold (parse-long hold)]
      (when (and (pos? at) (pos? hold))
        {:at at :hold hold}))))

(defn fill-file [n] (str (db/bundle n) "/fill.bin"))

(defn fillable
  "Whether a filesystem `stat -f -c %T` names `kind`, `size` bytes big, is
  one the cell may fill: a tmpfs no larger than max-fill-bytes. nil when
  it is, or why not."
  [kind size]
  (cond
    (not= "tmpfs" kind) (str "the store is on " kind ", not a tmpfs")
    (not (pos? size)) "the store's filesystem has no size"
    (> size max-fill-bytes) (str "the store's tmpfs is " size " bytes, over " max-fill-bytes)
    :else nil))

(defn- available
  "Bytes free on the filesystem holding `path`."
  [path]
  (-> (c/exec :df :-B1 :--output=avail path) str/split-lines last str/trim parse-long))

(defn fill!
  "Fills the filesystem under node's bundle with fill.bin until a write
  fails, if it is a small tmpfs. What it did."
  [test node]
  (let [n    (db/voter test node)
        b    (db/bundle n)
        kind (str/trim (c/exec :stat :-f :-c "%T" b))
        size (-> (c/exec :df :-B1 :--output=size b) str/split-lines last str/trim parse-long)]
    (if-let [why (fillable kind size)]
      {:node node :refused why}
      (let [before (available b)]
        ; dd stops at the first write the filesystem refuses (ENOSPC),
        ; which is the point.
        (c/su (c/exec :sh :-c (str "dd if=/dev/zero of=" (fill-file n)
                                   " bs=1M 2>/dev/null; sync; true")))
        {:node node :size size :free-before before :free-after (available b)}))))

(defn stop-line?
  "Whether node's coordd log holds the line a voter prints when it stops
  on a failure (\"this voter stops\"). A line written while the disk was
  full may be lost."
  [test node]
  (let [log (db/logfile (db/voter test node))]
    (boolean (meh (c/exec :grep :-q "this voter stops" log)))))

(defn clear!
  "Deletes node's fill.bin and restarts its coordd: killed first if it is
  still running. Whether it had already exited, and whether it said why."
  [test node]
  (let [n       (db/voter test node)
        running (boolean (meh (c/su (cu/daemon-running? (db/pidfile n)))))
        said    (stop-line? test node)]
    (c/su (c/exec :rm :-f (fill-file n)))
    (db/kill! test node)
    (db/start! test node)
    {:node node :exited (not running) :stop-line said}))

(defn target
  "The voter the cell fills: the one leading the highest ballot, from the
  voters' logs (db/primaries), or the first node when none is named."
  [test]
  (or (first (meh (jdb/primaries (:db test) test)))
      (first (:nodes test))))

(defrecord FillDisk [filled]
  n/Reflection
  (fs [_] #{:fill-disk :clear-disk})

  n/Nemesis
  (setup! [this _] this)

  (invoke! [_ test op]
    (case (:f op)
      :fill-disk
      (let [node (target test)
            done (get (c/on-nodes test [node] fill!) node)]
        (when-not (:refused done)
          (reset! filled node))
        (info "Fill:" done)
        (assoc op :value done))

      :clear-disk
      (if-let [node @filled]
        (let [done (get (c/on-nodes test [node] clear!) node)]
          (reset! filled nil)
          (info "Clear:" done)
          (assoc op :value done))
        (assoc op :value :nothing-filled))))

  ; A fill the run never cleared is deleted, so the store can be
  ; snarfed and the node torn down.
  (teardown! [_ test]
    (when-let [node @filled]
      (warn "Deleting" node "'s fill at teardown")
      (meh (c/on-nodes test [node]
                       (fn [test node]
                         (c/su (c/exec :rm :-f (fill-file (db/voter test node))))))))))

(defn package
  "The disk-full cell's nemesis, for tuplesky-test; nil without a spec."
  [spec]
  (when spec
    {:nemesis (FillDisk. (atom nil))
     :perf    #{{:name  "disk-full"
                 :fs    #{:fill-disk :clear-disk}
                 :start #{:fill-disk}
                 :stop  #{:clear-disk}
                 :color "#B0A0E8"}}}))
