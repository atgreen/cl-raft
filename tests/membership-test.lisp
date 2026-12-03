;;;; SPDX-FileCopyrightText: 2026 Anthony Green <green@moxielogic.com>
;;;; SPDX-License-Identifier: MIT
;;;;
;;;; Membership changes and the window between an entry being committed and
;;;; every member applying it.

(in-package #:cl-raft/tests)
(in-suite cl-raft)

(defun learner-sim (&optional (c-timeout 7))
  "Voters a and b, learner c, which wants to become a voter. a leads.  C-TIMEOUT
   is c's election timeout in ticks."
  (let ((sim (make-rsim '("a" "b" "c") `(("a" . 3) ("b" . 5) ("c" . ,c-timeout)))))
    (dolist (id '("a" "b" "c"))
      (cl-raft:raft-configure (rsim-node sim id)
                              '(("a" . :voter) ("b" . :voter) ("c" . :learner))))
    (rsim-run sim 10)
    sim))

(defun promote-c-and-stop-a (sim)
  "Have a commit the promotion of c, then cut a off before any heartbeat tells b
   or c that the entry is committed.  Returns the promotion's log index."
  (let ((a (rsim-node sim "a")) (index nil))
    ;; c qualifies once it has applied a commit of a's term.
    (loop repeat 20
          until (setf index (cl-raft:raft-propose-config a :add "c" :role :voter))
          do (rsim-tick sim))
    (is (integerp index) "a proposes the promotion")
    ;; One round: a sends the entry, b and c store it, and b's reply lets a
    ;; commit and apply it.  The commit index reaches b and c only on the next
    ;; heartbeat, which a never sends.
    (rsim-tick sim)
    (setf (rsim-groups sim) '(("b" "c") ("a")))
    index))

(defun check-survivors-finish-the-promotion (sim index &key leader)
  "After PROMOTE-C-AND-STOP-A: b and c elect one leader (LEADER, if given), and
   both apply the promotion."
  (let ((b (rsim-node sim "b")) (c (rsim-node sim "c")))
    (let ((leaders (remove "a" (rsim-leaders sim) :test #'equal)))
      (is (= 1 (length leaders)) "b and c elect one leader, got ~S" leaders)
      (when leader
        (is (equal (list leader) leaders) "~A leads, got ~S" leader leaders)))
    (dolist (node (list b c))
      (is (<= index (cl-raft::raft-node-last-applied node)) "and apply the promotion")
      (is (eq :voter (cl-raft::raft-member-role node "c"))))
    (is (eq :voter (cl-raft::raft-node-self-role c)))))

(test survivors-elect-a-leader-after-a-committed-promotion
  "cl-raft#6.  a and b commit the promotion of c, and a stops before b or c
learns the entry is committed.  Under the committed membership, b and c are two
of three voters, so they must elect a leader and finish applying the change."
  (let* ((sim (learner-sim))
         (index (promote-c-and-stop-a sim))
         (a (rsim-node sim "a")) (b (rsim-node sim "b")) (c (rsim-node sim "c")))
    (is (eq :leader (cl-raft::raft-node-role a)))
    (is (<= index (cl-raft::raft-node-last-applied a)) "a applied the promotion")
    (is (eq :voter (cl-raft::raft-member-role a "c")))
    (dolist (node (list b c))
      (is (= index (cl-raft::raft-last-log-index node)) "the survivor stored it")
      (is (< (cl-raft::raft-node-commit-index node) index) "but does not know it committed"))
    (rsim-run sim 60)
    (check-survivors-finish-the-promotion sim index)))

(test a-voter-elected-after-a-committed-promotion-commits-under-it
  "As above, but c's election timeout is long, so b campaigns first and wins
with c's vote.  b has not applied the promotion, so it must count c's
acknowledgements to commit anything: under the membership it has applied, a's
are needed, and a is gone."
  (let* ((sim (learner-sim 60))
         (index (promote-c-and-stop-a sim)))
    (rsim-run sim 150)
    (check-survivors-finish-the-promotion sim index :leader "b")))

(defun follower-with-members (id members)
  "A follower ID in a cluster with the applied membership MEMBERS, an alist
   (id . role), whose sent messages are collected in a list returned second."
  (let* ((sent (list nil))
         (node (cl-raft:make-raft-node
                :id id :peers nil
                :timeout-fn (lambda () 3)
                :send-fn (lambda (to msg) (push (cons to msg) (car sent))))))
    (cl-raft:raft-configure node members)
    (cl-raft:raft-reset-election-timer node)
    (values node sent)))

(defun sorted-voters (node)
  (sort (copy-list (cl-raft::raft-quorum-voters node)) #'string<))

(defun store-config-entry (node term members)
  "Append, without committing, a :raft-config entry for MEMBERS at TERM."
  (cl-raft::raft-log-append node (cl-raft::make-raft-entry
                                  :term term :command (list :raft-config :members members))))

(test an-unapplied-config-entry-counts-for-quorum-until-it-is-truncated
  "The newest membership in the log counts for quorum before it is applied, and
stops counting if a new leader truncates it."
  (let ((node (follower-with-members "b" '(("a" . :voter) ("b" . :voter) ("c" . :learner)))))
    (is (equal '("a" "b") (sorted-voters node)))
    (is (= 2 (cl-raft:raft-majority node)))
    (store-config-entry node 1 '(("a" . :voter) ("b" . :voter) ("c" . :voter)))
    (is (equal '("a" "b" "c") (sorted-voters node)))
    (is (= 2 (cl-raft:raft-majority node)))
    (is (eq :learner (cl-raft:raft-member-role node "c")) "other effects wait for apply")
    (cl-raft::raft-log-truncate node 1)
    (is (equal '("a" "b") (sorted-voters node)))))

(test a-voter-removed-by-an-unapplied-entry-does-not-campaign
  (multiple-value-bind (node sent)
      (follower-with-members "c" '(("a" . :voter) ("b" . :voter) ("c" . :voter)))
    (store-config-entry node 1 '(("a" . :voter) ("b" . :voter)))
    (dotimes (i 20) (cl-raft:raft-tick node))
    (is (null (cl-raft::raft-node-pre-vote-term node)))
    (is (null (car sent)) "it asks no one for a vote")))

(test a-learner-promoted-by-an-unapplied-entry-campaigns-among-the-new-voters
  (multiple-value-bind (node sent)
      (follower-with-members "c" '(("a" . :voter) ("b" . :voter) ("c" . :learner)))
    (store-config-entry node 1 '(("a" . :voter) ("b" . :voter) ("c" . :voter)))
    (dotimes (i 5) (cl-raft:raft-tick node))
    (is (cl-raft::raft-node-pre-vote-term node))
    (is (equal '("a" "b") (sort (remove-duplicates (mapcar #'car (car sent)) :test #'equal)
                                #'string<)))))

(test votes-from-outside-the-quorum-membership-do-not-count
  "A candidate counts grants only from members whose votes count."
  (let ((node (follower-with-members "a" '(("a" . :voter) ("b" . :voter) ("c" . :voter)
                                           ("l" . :learner)))))
    (cl-raft::raft-become-candidate node)
    (dolist (from '("l" "stranger"))
      (cl-raft::raft-handle-request-vote-reply
       node (list :type :request-vote-reply :term (cl-raft::raft-node-current-term node)
                  :from from :granted t)))
    (is (eq :candidate (cl-raft::raft-node-role node)) "a learner and a stranger are not a quorum")
    (cl-raft::raft-handle-request-vote-reply
     node (list :type :request-vote-reply :term (cl-raft::raft-node-current-term node)
                :from "b" :granted t))
    (is (eq :leader (cl-raft::raft-node-role node)))))

(test quorum-membership-ignores-entries-a-snapshot-covers
  "While a snapshot is being installed, applied lags the snapshot; the entries
in between are not in the log, and looking for a newer membership skips them."
  (let ((node (follower-with-members "b" '(("a" . :voter) ("b" . :voter)))))
    (setf (cl-raft::raft-node-snapshot-index node) 5
          (cl-raft::raft-node-snapshot-term node) 1)
    (is (zerop (cl-raft::raft-node-last-applied node)))
    (is (equal '("a" "b") (sorted-voters node)))
    (store-config-entry node 1 '(("a" . :voter) ("b" . :voter) ("c" . :voter)))
    (is (= 6 (cl-raft::raft-last-log-index node)))
    (is (equal '("a" "b" "c") (sorted-voters node)))))

(test a-lone-leader-adding-a-member-keeps-quorum-until-it-can-answer
  "A member counts for CheckQuorum from the moment its admission is in the
leader's log.  A lone leader that admits one just before a CheckQuorum period
ends stays leader, and steps down only if the member stays silent through the
next full period."
  (let ((node (cl-raft:make-raft-node :id "a" :peers nil :timeout-fn (lambda () 10)
                                      :send-fn (lambda (to msg) (declare (ignore to msg))))))
    (cl-raft:raft-configure node '(("a" . :voter)))
    (cl-raft:raft-reset-election-timer node)
    (loop repeat 30 until (cl-raft:raft-leader-p node) do (cl-raft:raft-tick node))
    (is (cl-raft:raft-leader-p node))
    (setf (cl-raft::raft-node-check-quorum-elapsed node)
          (1- (cl-raft::raft-node-election-timeout node)))
    (is (integerp (cl-raft:raft-propose-config node :add "w" :role :witness :address '("h" 1))))
    (is (equal '("a" "w") (sort (copy-list (cl-raft::raft-quorum-voters node)) #'string<)))
    (cl-raft:raft-tick node)
    (is (zerop (cl-raft::raft-node-check-quorum-elapsed node)) "a CheckQuorum period ended")
    (is (cl-raft:raft-leader-p node) "the new member counts as heard for the period under way")
    (loop repeat (cl-raft::raft-node-election-timeout node) do (cl-raft:raft-tick node))
    (is (not (cl-raft:raft-leader-p node)) "but a member that never answers still counts against it")))
;;; Addresses come with a stored membership entry, before it is applied.

(defun address-test-follower (&optional (id "b"))
  "Follower ID of voters a and b, with an address book, counting its
   ON-CONFIGURED calls.  Returns the node, its sent messages and the count."
  (multiple-value-bind (node sent) (follower-with-members id '(("a" . :voter) ("b" . :voter)))
    (let ((calls (list 0)))
      (setf (gethash "a" (cl-raft::raft-node-peer-addresses node)) '("h" 1)
            (gethash "b" (cl-raft::raft-node-peer-addresses node)) '("h" 2)
            (cl-raft::raft-node-on-configured node) (lambda (n) (declare (ignore n)) (incf (car calls))))
      (values node sent calls))))

(defparameter +admit-d+
  '(:raft-config :members (("a" . :voter) ("b" . :voter) ("d" . :voter))
    :addresses (("a" "elsewhere" 9) ("b" "h" 2) ("d" "h" 4))
    :api-urls (("d" . "https://d"))))

(test a-stored-membership-entry-teaches-new-addresses-before-it-is-applied
  "A follower that stores an entry admitting d can reach d at once.  An address
it already has changes only when the entry is applied."
  (multiple-value-bind (node sent calls) (address-test-follower)
    (declare (ignore sent))
    (cl-raft::raft-handle-append-entries
     node (list :term 1 :from "a" :prev-log-index 0 :prev-log-term 0 :leader-commit 0
                :entries (list (cl-raft::make-raft-entry :index 1 :term 1 :command +admit-d+))))
    (is (= 1 (cl-raft::raft-last-log-index node)))
    (is (zerop (cl-raft::raft-node-last-applied node)))
    (is (equal '("h" 4) (gethash "d" (cl-raft::raft-node-peer-addresses node))))
    (is (equal "https://d" (gethash "d" (cl-raft::raft-node-api-urls node))))
    (is (equal '("h" 1) (gethash "a" (cl-raft::raft-node-peer-addresses node))) "a's address is kept")
    (is (null (gethash "d" (cl-raft::raft-node-roles node))) "d's role waits for apply")
    (is (= 1 (car calls)) "the transport is told once, to open d's link")
    (cl-raft::raft-handle-append-entries
     node (list :term 1 :from "a" :prev-log-index 1 :prev-log-term 1 :leader-commit 0 :entries nil))
    (is (= 1 (car calls)) "and not again for addresses it knows")))

(test a-new-leader-replicates-to-a-voter-it-knows-only-from-its-log
  "A transport reaches only members in the address book, as gr8s's links do."
  (multiple-value-bind (node sent) (address-test-follower)
    (let ((send (cl-raft::raft-node-send-fn node)))
      (setf (cl-raft::raft-node-send-fn node)
            (lambda (to msg)
              (when (nth-value 1 (gethash to (cl-raft::raft-node-peer-addresses node)))
                (funcall send to msg)))))
    (cl-raft::raft-log-append node (cl-raft::make-raft-entry :term 1 :command +admit-d+))
    (cl-raft::raft-become-candidate node)
    (cl-raft::raft-handle-request-vote-reply
     node (list :type :request-vote-reply :term (cl-raft::raft-node-current-term node)
                :from "a" :granted t))
    (is (eq :leader (cl-raft::raft-node-role node)))
    (is (find-if (lambda (m) (and (equal "d" (car m)) (eq :append-entries (getf (cdr m) :type))))
                 (car sent))
        "it sends d an append")))

(test a-snapshot-restore-keeps-addresses-named-by-later-entries
  "Restoring a snapshot replaces the address books; membership entries after the
boundary still name peers."
  (multiple-value-bind (node) (address-test-follower)
    (setf (gethash "x" (cl-raft::raft-node-peer-addresses node)) '("h" 99))
    (cl-raft::raft-log-append node (cl-raft::make-raft-entry :term 1 :command +admit-d+))
    (let* ((source (follower-with-members "a" '(("a" . :voter) ("b" . :voter))))
           (state (progn (setf (gethash "a" (cl-raft::raft-node-peer-addresses source)) '("h" 1))
                         (cl-raft::raft-capture-snapshot source nil 0))))
      (cl-raft::raft-restore-snapshot-contents node state))
    (is (equal '("h" 1) (gethash "a" (cl-raft::raft-node-peer-addresses node))))
    (is (equal '("h" 4) (gethash "d" (cl-raft::raft-node-peer-addresses node))))
    (is (null (nth-value 1 (gethash "x" (cl-raft::raft-node-peer-addresses node))))
        "the snapshot's book replaced the old one")))

(test recovery-learns-addresses-from-an-uncommitted-membership-entry
  (with-raft-temp-dir (path)
    (let ((node (make-standalone-node :storage (cl-raft:open-file-raft-storage path)))
          (recovered (make-standalone-node)))
      (unwind-protect
           (progn
             (cl-raft:raft-configure node '(("n1" . :voter)))
             (cl-raft::raft-log-append
              node (cl-raft::make-raft-entry
                    :term 1 :command '(:raft-config :members (("n1" . :voter) ("d" . :voter))
                                       :addresses (("n1" "h" 1) ("d" "h" 4)))))
             (cl-raft::close-file-raft-storage (cl-raft::raft-node-storage node))
             (cl-raft:recover-raft-node recovered path)
             (is (zerop (cl-raft::raft-node-commit-index recovered)))
             (is (equal '("h" 4) (gethash "d" (cl-raft::raft-node-peer-addresses recovered))))
             (is (null (gethash "d" (cl-raft::raft-node-roles recovered)))))
        (when (cl-raft::raft-node-storage recovered)
          (cl-raft::close-file-raft-storage (cl-raft::raft-node-storage recovered)))))))
