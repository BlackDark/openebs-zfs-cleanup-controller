package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	zfsv1 "github.com/blackdark/openebs-zfsvolume-cleanup-controller/pkg/apis/zfs/v1"
	"github.com/blackdark/openebs-zfsvolume-cleanup-controller/pkg/config"
)

func TestReconcileDeletesOnlyInScope(t *testing.T) {
	tests := []struct {
		name            string
		namespaceFilter string
		labelSelector   string
		wantDeleted     bool
	}{
		{name: "no filters", wantDeleted: true},
		{name: "matching filters", namespaceFilter: "openebs", labelSelector: "cleanup=yes", wantDeleted: true},
		{name: "other namespace", namespaceFilter: "elsewhere"},
		{name: "other label", labelSelector: "cleanup=no"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = zfsv1.AddToScheme(scheme)
			_ = corev1.AddToScheme(scheme)
			volume := &zfsv1.ZFSVolume{ObjectMeta: metav1.ObjectMeta{
				Name:              "orphan",
				Namespace:         "openebs",
				Labels:            map[string]string{"cleanup": "yes"},
				CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
			}}
			k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(volume).Build()
			cfg := testConfig()
			cfg.DryRun = false
			cfg.NamespaceFilter = tt.namespaceFilter
			cfg.LabelSelector = tt.labelSelector
			key := types.NamespacedName{Namespace: "openebs", Name: "orphan"}

			_, err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			err = k8s.Get(context.Background(), key, &zfsv1.ZFSVolume{})
			if deleted := errors.IsNotFound(err); deleted != tt.wantDeleted {
				t.Errorf("deleted = %v, want %v (get error: %v)", deleted, tt.wantDeleted, err)
			}
		})
	}
}

func TestReconcileKeepsBoundVolumeDespitePVSelectorEnv(t *testing.T) {
	t.Setenv("PV_LABEL_SELECTOR", "cleanup=yes")
	t.Setenv("DRY_RUN", "false")
	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	scheme := runtime.NewScheme()
	_ = zfsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	volume := &zfsv1.ZFSVolume{ObjectMeta: metav1.ObjectMeta{
		Name:              "in-use",
		Namespace:         "openebs",
		CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
	}}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "in-use"},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{VolumeHandle: "in-use"}},
			ClaimRef:               &corev1.ObjectReference{Namespace: "default", Name: "data"},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "data"}}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(volume, pv, pvc).Build()
	key := types.NamespacedName{Namespace: "openebs", Name: "in-use"}

	if _, err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if err := k8s.Get(context.Background(), key, &zfsv1.ZFSVolume{}); err != nil {
		t.Errorf("bound ZFSVolume must be kept: %v", err)
	}
}

func TestReconcilePrefersVolumeHandleOverPVName(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = zfsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	volume := &zfsv1.ZFSVolume{ObjectMeta: metav1.ObjectMeta{
		Name:              "a-volume",
		Namespace:         "openebs",
		CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
	}}
	sameName := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "a-volume"}}
	bound := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "z-bound"},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{VolumeHandle: "a-volume"}},
			ClaimRef:               &corev1.ObjectReference{Namespace: "default", Name: "data"},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "data"}}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(volume, sameName, bound, pvc).Build()
	cfg := testConfig()
	key := types.NamespacedName{Namespace: "openebs", Name: "a-volume"}

	if _, err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if err := k8s.Get(context.Background(), key, &zfsv1.ZFSVolume{}); err != nil {
		t.Errorf("bound ZFSVolume must be kept: %v", err)
	}
}

func TestDeleteRechecksScopeOnLatestVersion(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = zfsv1.AddToScheme(scheme)
	stored := &zfsv1.ZFSVolume{ObjectMeta: metav1.ObjectMeta{Name: "orphan", Namespace: "openebs"}}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(stored).Build()
	cfg := testConfig()
	cfg.LabelSelector = "cleanup=yes"
	validated := stored.DeepCopy()
	validated.Labels = map[string]string{"cleanup": "yes"}

	err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).deleteZFSVolume(context.Background(), validated)

	if err == nil {
		t.Error("expected an error for a volume that left the filters")
	}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(stored), &zfsv1.ZFSVolume{}); err != nil {
		t.Errorf("ZFSVolume must be kept: %v", err)
	}
}

func TestDeleteRechecksPreserveAnnotationOnLatestVersion(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = zfsv1.AddToScheme(scheme)
	stored := &zfsv1.ZFSVolume{ObjectMeta: metav1.ObjectMeta{
		Name:        "orphan",
		Namespace:   "openebs",
		Annotations: map[string]string{"zfs.openebs.io/preserve": "true"},
	}}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(stored).Build()
	cfg := testConfig()
	validated := stored.DeepCopy()
	validated.Annotations = nil

	err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).deleteZFSVolume(context.Background(), validated)

	if err == nil {
		t.Error("expected an error when preserve annotation is added before delete")
	}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(stored), &zfsv1.ZFSVolume{}); err != nil {
		t.Errorf("preserved ZFSVolume must be kept: %v", err)
	}
}

func TestFindOrphanedFailsClosedOnInvalidLabelSelector(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = zfsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	volume := &zfsv1.ZFSVolume{ObjectMeta: metav1.ObjectMeta{
		Name:              "orphan",
		Namespace:         "openebs",
		CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
	}}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(volume).Build()
	cfg := testConfig()
	cfg.DryRun = false
	cfg.LabelSelector = "invalid===selector"

	result, err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).findOrphanedZFSVolumes(context.Background())

	if err == nil {
		t.Fatal("expected error for invalid label selector")
	}
	if result == nil {
		t.Fatal("expected non-nil ReconcileResult on error")
	}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(volume), &zfsv1.ZFSVolume{}); err != nil {
		t.Errorf("ZFSVolume must not be deleted when selector is invalid: %v", err)
	}
}

func TestExecuteCleanupReturnsNonNilResultOnListError(t *testing.T) {
	// Empty scheme causes ZFSVolumeList to fail during List.
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	k8s := fake.NewClientBuilder().WithScheme(scheme).Build()
	cfg := testConfig()
	cfg.CronJobMode = true

	result, err := NewZFSVolumeReconciler(k8s, scheme, cfg, zap.New()).ExecuteCleanup(context.Background())

	if err == nil {
		t.Fatal("expected error when listing ZFSVolumes fails")
	}
	if result == nil {
		t.Fatal("expected non-nil ReconcileResult on list error")
	}
}
