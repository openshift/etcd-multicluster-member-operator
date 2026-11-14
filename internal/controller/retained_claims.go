/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// retainedSweepInterval is how often the sweep looks for unadopted retained
// claims, and retainedClaimGrace is how long a retained claim outlives the
// absence of its Member: long enough for the control operator to delete the
// predecessor and create the successor across a reconcile (or an operator
// restart), short enough that an abandoned retention cannot leak storage
// indefinitely. Both are fields so tests can shrink them.
const (
	retainedSweepInterval = 10 * time.Minute
	retainedClaimGrace    = time.Hour
)

// RetainedClaimSweep collects the data claims a deleted Member retained
// (#42) when no successor Member ever adopted them. A retained claim is a
// leak by design: its owner references were cleared so garbage collection
// would not delete it with its Member, so nothing else ever will. The sweep
// lists claims cluster-wide on a slow ticker with a direct (non-cached)
// client, and deletes one only when both hold:
//
//   - no Member of the claim's retained-for identity exists — the successor
//     would adopt the claim on its first reconcile — and
//   - the claim's retained-at is older than the grace period, so a
//     deletion-and-recreation in flight is never raced.
//
// It runs leader-elected: one sweep per operator fleet, and none while the
// operator is standby.
type RetainedClaimSweep struct {
	client.Client

	// OperatorNamespace is where the sweep's events are recorded: the
	// operator's own namespace, since the Member the claim belonged to —
	// and with it the claim's own namespace's story — is gone.
	OperatorNamespace string

	// Interval defaults to retainedSweepInterval; RetentionPeriod defaults
	// to retainedClaimGrace. Zero means the default.
	Interval        time.Duration
	RetentionPeriod time.Duration
}

var _ manager.LeaderElectionRunnable = (*RetainedClaimSweep)(nil)

// NeedLeaderElection keeps the sweep to the elected leader: it only writes,
// never serves, and a standby sweep would double the events.
func (s *RetainedClaimSweep) NeedLeaderElection() bool { return true }

// Start runs the sweep until the context ends.
func (s *RetainedClaimSweep) Start(ctx context.Context) error {
	interval := s.Interval
	if interval == 0 {
		interval = retainedSweepInterval
	}
	s.sweep(ctx) // a restart with aged orphans should not wait a full tick
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.sweep(ctx)
		}
	}
}

// sweep is one pass. Errors are logged, never returned: a pass that cannot
// list must not stop the runnable, and a claim that cannot be deleted is
// simply seen again next pass.
func (s *RetainedClaimSweep) sweep(ctx context.Context) {
	log := logf.FromContext(ctx).WithValues("sweep", "retained-claims")

	var claims corev1.PersistentVolumeClaimList
	if err := s.List(ctx, &claims); err != nil {
		log.Error(err, "Failed to list claims for the retention sweep")
		return
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		retainedFor := claim.Annotations[annRetainedFor]
		ns, name, found := strings.Cut(retainedFor, "/")
		if !found || ns == "" || name == "" {
			continue // not a retention marker we wrote; not ours to interpret
		}
		memberKey := types.NamespacedName{Namespace: ns, Name: name}

		// A Member of that identity — successor or predecessor not gone
		// yet — keeps the claim: adoption clears the annotations on the
		// successor's first reconcile.
		var member memberv1alpha1.Member
		err := s.Get(ctx, memberKey, &member)
		if err == nil {
			continue
		}
		if !apierrors.IsNotFound(err) {
			log.Error(err, "Failed to read Member of a retained claim", "member", memberKey)
			continue
		}

		// The grace window. An unparseable or missing retained-at is not
		// younger than the grace period, so the claim is collected; the
		// retention path always writes both annotations, so this is a
		// hand-crafted marker, and erring toward collection is the sweep's
		// job.
		retainedAt, err := time.Parse(time.RFC3339, claim.Annotations[annRetainedAt])
		grace := s.RetentionPeriod
		if grace == 0 {
			grace = retainedClaimGrace
		}
		if err == nil && time.Since(retainedAt) < grace {
			continue
		}

		if err := s.Delete(ctx, claim); client.IgnoreNotFound(err) != nil {
			log.Error(err, "Failed to delete an unadopted retained claim", "claim",
				client.ObjectKeyFromObject(claim), "member", memberKey)
			continue
		}
		log.Info("Deleted an unadopted retained claim",
			"claim", client.ObjectKeyFromObject(claim), "member", memberKey,
			"retainedAt", claim.Annotations[annRetainedAt])
		s.record(ctx, claim, memberKey)
	}
}

// record emits the sweep's event in the operator's namespace — not the
// claim's: the claim is being deleted and the Member it belonged to is
// gone, so the operator's namespace is the only place left to look. The
// involved object still names the claim, so the event says what was lost.
// Written directly rather than through a recorder: a recorder derives the
// event's namespace from its subject, which would put this event in a
// namespace whose story is ending.
func (s *RetainedClaimSweep) record(ctx context.Context, claim *corev1.PersistentVolumeClaim, memberKey types.NamespacedName) {
	log := logf.FromContext(ctx)
	now := metav1.Now()
	event := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "retained-claim-sweep.",
			Namespace:    s.OperatorNamespace,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:            "PersistentVolumeClaim",
			APIVersion:      "v1",
			Namespace:       claim.Namespace,
			Name:            claim.Name,
			UID:             claim.UID,
			ResourceVersion: claim.ResourceVersion,
		},
		Type:   corev1.EventTypeNormal,
		Reason: "RetainedClaimDeleted",
		Message: fmt.Sprintf("Deleted claim %s/%s retained for absent Member %s (no successor adopted it)",
			claim.Namespace, claim.Name, memberKey.String()),
		// Legacy-style (Source and timestamps, no eventTime): the same
		// shape client-go's recorder writes for the operator's other
		// events, and the shape `kubectl get events` reads.
		Source:         corev1.EventSource{Component: "retained-claims-sweep"},
		FirstTimestamp: now,
		LastTimestamp:  now,
		Count:          1,
	}
	if err := s.Create(ctx, event); err != nil {
		log.Error(err, "Failed to record the retained-claim sweep event", "claim",
			client.ObjectKeyFromObject(claim))
	}
}
