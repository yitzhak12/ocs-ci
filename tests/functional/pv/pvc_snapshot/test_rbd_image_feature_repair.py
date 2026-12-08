"""
Tests for detection and offline repair of RBD PVC images that are missing the
``exclusive-lock``, ``object-map`` and ``fast-diff`` features.

A StorageClass whose ``imageFeatures`` lack these features produces PVC images
without them. ODF 5.1 repairs the intermediate parent images (clone ``-temp``
images and ``csi-snap-*`` images) automatically while provisioning. The PVC
images themselves are repaired offline, after the workloads are stopped.

The dedicated ODF CLI scan/repair command is not available yet, so the
detection and repair are implemented in ``get_missing_rbd_image_features`` and
``repair_rbd_image`` of ``ocs_ci.helpers.rbd_image_feature_helpers``. Replace
only those two functions when the dedicated command lands.

Alert checks are not covered because they are not verified yet.

RHSTOR-9634
"""

import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import green_squad
from ocs_ci.framework.testlib import (
    ManageTest,
    skipif_ocs_version,
    tier1,
)
from ocs_ci.helpers import helpers
from ocs_ci.helpers.odf_cli import odf_cli_setup_helper
from ocs_ci.helpers.rbd_image_feature_helpers import (
    BASIC_RBD_IMAGE_FEATURES,
    REQUIRED_RBD_IMAGE_FEATURES,
    get_missing_rbd_image_features,
    get_omap_generator_logs,
    get_rbd_image_inventory,
    repair_rbd_image,
    time_rbd_diff,
    verify_automatic_parent_repair,
    verify_rbd_image_repaired,
    wait_for_no_rbd_image_watchers,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.resources.pod import (
    cal_md5sum,
    check_file_existence,
    delete_pods,
    get_file_path,
    verify_data_integrity,
)

log = logging.getLogger(__name__)

PVC_SIZE_GI = 20


@green_squad
@tier1
@skipif_ocs_version("<5.1")
class TestRbdImageFeatureRepair(ManageTest):
    """
    Detect and repair RBD PVC images created without the
    exclusive-lock, object-map and fast-diff features.
    """

    @pytest.fixture(autouse=True)
    def setup(
        self,
        rbd_storageclass_with_image_features_factory,
        project_factory,
        pvc_factory,
        snapshot_factory,
        snapshot_restore_factory,
        pvc_clone_factory,
        pod_factory,
    ):
        """
        Initialize the ODF CLI runner, create the test StorageClass and store
        the factories.

        The factories are requested so that pods are deleted before the clones,
        restores, snapshots and PVCs, and the StorageClass is deleted last.
        """
        self.odf_cli_runner = odf_cli_setup_helper()
        self.sc = rbd_storageclass_with_image_features_factory(BASIC_RBD_IMAGE_FEATURES)
        self.default_sc = helpers.default_storage_class(constants.CEPHBLOCKPOOL)
        self.pool = self.sc.get()["parameters"]["pool"]
        self.project = project_factory()
        self.pvc_factory = pvc_factory
        self.snapshot_factory = snapshot_factory
        self.snapshot_restore_factory = snapshot_restore_factory
        self.pvc_clone_factory = pvc_clone_factory
        self.pod_factory = pod_factory

    def _create_pod(self, pvc):
        """
        Create a pod that mounts the PVC.
        """
        return self.pod_factory(
            interface=constants.CEPHBLOCKPOOL, pvc=pvc, status=constants.STATUS_RUNNING
        )

    def _write_file(self, pod, name, size_mb):
        """
        Write a file to the pod volume with fio and return its md5sum.

        Args:
            pod (Pod): Pod that mounts the volume
            name (str): File name
            size_mb (int): File size in MiB

        Returns:
            str: The md5sum of the file
        """
        pod.run_io(
            storage_type="fs",
            size=f"{size_mb}M",
            io_direction="wo",
            runtime=0,
            rate="1g",
            rate_process=None,
            bs="1M",
            fio_filename=name,
            end_fsync=1,
        )
        pod.get_fio_results()
        return cal_md5sum(pod, name)

    def _verify_files(self, pod, expected):
        """
        Verify that the files exist and have the saved checksums.

        Args:
            pod (Pod): Pod that mounts the volume
            expected (dict): File name to md5sum
        """
        for name, md5sum in expected.items():
            log.assertion(f"Checksum of {name} on pod {pod.name} is unchanged")
            verify_data_integrity(pod, name, md5sum)

    def _verified_io(self, pod, prefix, rounds=3, size_mb=16):
        """
        Write files and read them back, verifying their checksums.

        Args:
            pod (Pod): Pod that mounts the volume
            prefix (str): File name prefix
            rounds (int): Number of files to write
            size_mb (int): Size of each file in MiB

        Returns:
            dict: File name to md5sum of the written files
        """
        written = {}
        for index in range(rounds):
            name = f"{prefix}-{index}.bin"
            written[name] = self._write_file(pod, name, size_mb)
        self._verify_files(pod, written)
        return written

    def _file_exists(self, pod, name):
        """
        Check if a file exists on the pod volume.
        """
        return check_file_existence(pod, get_file_path(pod, name))

    def _stop_pods(self, pods, pvcs):
        """
        Delete the pods and wait until the volumes are detached and the RBD
        images have no watchers.

        Args:
            pods (list): Pods to delete
            pvcs (list): PVCs mounted by the pods
        """
        delete_pods(pods)
        log.assertion("VolumeAttachments of the stopped workloads are gone")
        assert helpers.wait_for_volume_detachment(
            pvcs
        ), "Volumes were not detached after the pods were deleted"
        wait_for_no_rbd_image_watchers(
            self.pool, [pvc.get_rbd_image_name for pvc in pvcs]
        )

    def test_detect_and_repair_pvc_images_offline(self):
        """
        Detect PVC images that lack exclusive-lock, object-map and fast-diff
        and repair them offline.

        Steps:
            1. Create the test StorageClass (done by the fixture) and a healthy
               control PVC from the default StorageClass.
            2. Create PVC P0 with a snapshot, a clone and a restore on the test
               StorageClass. Record checksums, image IDs and parents. Verify the
               PVC images lack the features and time ``rbd diff``.
            3. Run verified I/O and check that the intermediate parents were
               repaired automatically by the CSI controller.
            4. Stop the pods and repair the three PVC images offline.
            5. Remount, verify data, I/O, image IDs and parents, and rerun the
               detection and ``rbd diff``.
            6. Create a new PVC on the unchanged test StorageClass and verify it
               is usable and still lacks the features, and that the repaired
               and the healthy PVCs are intact.
        """
        log.test_step("Create the healthy control PVC from the default StorageClass")
        control_pvc = self.pvc_factory(
            interface=constants.CEPHBLOCKPOOL,
            project=self.project,
            storageclass=self.default_sc,
            size=PVC_SIZE_GI,
            status=constants.STATUS_BOUND,
        )
        control_pod = self._create_pod(control_pvc)
        control_files = {
            "control.bin": self._write_file(control_pod, "control.bin", 16)
        }
        control_image = control_pvc.get_rbd_image_name
        log.assertion("The control image has all the required features")
        assert not get_missing_rbd_image_features(self.pool, control_image)

        log.test_step(
            "Create P0, snapshot S0, a clone and a restore on the test StorageClass"
        )
        p0_pvc = self.pvc_factory(
            interface=constants.CEPHBLOCKPOOL,
            project=self.project,
            storageclass=self.sc,
            size=PVC_SIZE_GI,
            status=constants.STATUS_BOUND,
        )
        p0_pod = self._create_pod(p0_pvc)
        p0_files = {"original.bin": self._write_file(p0_pod, "original.bin", 128)}
        snapshot = self.snapshot_factory(p0_pvc)
        p0_files["later.bin"] = self._write_file(p0_pod, "later.bin", 64)

        clone_pvc = self.pvc_clone_factory(p0_pvc, storageclass=self.sc.name)
        restore_pvc = self.snapshot_restore_factory(
            snapshot, storageclass=self.sc.name, status=constants.STATUS_BOUND
        )
        clone_pod = self._create_pod(clone_pvc)
        restore_pod = self._create_pod(restore_pvc)
        clone_files = {
            "original.bin": p0_files["original.bin"],
            "later.bin": p0_files["later.bin"],
        }
        clone_files["clone-only.bin"] = self._write_file(
            clone_pod, "clone-only.bin", 32
        )
        restore_files = {"original.bin": p0_files["original.bin"]}
        restore_files["restore-only.bin"] = self._write_file(
            restore_pod, "restore-only.bin", 32
        )
        log.assertion(
            "The clone has the source files and the restore excludes later.bin"
        )
        self._verify_files(clone_pod, clone_files)
        self._verify_files(restore_pod, restore_files)
        assert not self._file_exists(restore_pod, "later.bin")

        pvcs = {
            "p0": p0_pvc,
            "clone": clone_pvc,
            "restore": restore_pvc,
        }
        images = {name: pvc.get_rbd_image_name for name, pvc in pvcs.items()}
        inventory_before = {
            name: get_rbd_image_inventory(self.pool, image)
            for name, image in images.items()
        }
        log.info(f"RBD image inventory before the repair: {inventory_before}")

        log.test_step("Verify the PVC images lack the required features")
        for name, image in images.items():
            missing = get_missing_rbd_image_features(self.pool, image)
            log.assertion(
                f"The {name} image {image} lacks {REQUIRED_RBD_IMAGE_FEATURES}"
            )
            assert missing == list(REQUIRED_RBD_IMAGE_FEATURES), (
                f"Image {image} should be missing all required features, "
                f"got {missing}"
            )

        log.test_step("Run verified I/O and check the automatic repair of the parents")
        p0_files.update(self._verified_io(p0_pod, "io"))
        clone_files.update(self._verified_io(clone_pod, "io"))
        restore_files.update(self._verified_io(restore_pod, "io"))
        control_files.update(self._verified_io(control_pod, "io"))
        controller_logs = get_omap_generator_logs()
        verify_automatic_parent_repair(self.pool, images["clone"], controller_logs)
        verify_automatic_parent_repair(self.pool, images["restore"], controller_logs)

        log.test_step("Stop the pods and repair the three PVC images offline")
        self._stop_pods(
            [p0_pod, clone_pod, restore_pod, control_pod],
            [p0_pvc, clone_pvc, restore_pvc, control_pvc],
        )
        diff_before = {
            name: time_rbd_diff(self.pool, images[name])
            for name in ("clone", "restore")
        }
        for image in images.values():
            repair_rbd_image(self.odf_cli_runner, self.pool, image)

        log.test_step("Verify the features, object maps, image IDs and parents")
        for name, image in images.items():
            verify_rbd_image_repaired(self.pool, image)
            inventory_after = get_rbd_image_inventory(self.pool, image)
            log.assertion(f"The {name} image ID and parent are unchanged")
            assert inventory_after == inventory_before[name]
        diff_after = {
            name: time_rbd_diff(self.pool, images[name])
            for name in ("clone", "restore")
        }
        for name in ("clone", "restore"):
            elapsed_before, extents_before = diff_before[name]
            elapsed_after, extents_after = diff_after[name]
            log.assertion(f"The {name} rbd diff extents are unchanged by the repair")
            assert sorted(extents_before, key=lambda e: e["offset"]) == sorted(
                extents_after, key=lambda e: e["offset"]
            )
            log.assertion(f"The {name} rbd diff is faster after the repair")
            assert elapsed_after < elapsed_before, (
                f"rbd diff of the {name} took {elapsed_after:.3f}s after "
                f"the repair and {elapsed_before:.3f}s before it"
            )

        log.test_step(
            "Remount the PVCs, verify the data, resume I/O and rerun detection"
        )
        p0_pod = self._create_pod(p0_pvc)
        clone_pod = self._create_pod(clone_pvc)
        restore_pod = self._create_pod(restore_pvc)
        control_pod = self._create_pod(control_pvc)
        for pod, files in (
            (p0_pod, p0_files),
            (clone_pod, clone_files),
            (restore_pod, restore_files),
            (control_pod, control_files),
        ):
            self._verify_files(pod, files)
        log.assertion("The restore still excludes later.bin and the clone keeps it")
        assert not self._file_exists(restore_pod, "later.bin")
        assert self._file_exists(clone_pod, "later.bin")
        for pod in (p0_pod, clone_pod, restore_pod, control_pod):
            self._verified_io(pod, "resumed", rounds=1)
        for name, image in images.items():
            log.assertion(
                f"The detection finds no missing features on the {name} image"
            )
            assert not get_missing_rbd_image_features(self.pool, image)

        log.test_step("Create a new PVC on the unchanged test StorageClass")
        standalone_pvc = self.pvc_factory(
            interface=constants.CEPHBLOCKPOOL,
            project=self.project,
            storageclass=self.sc,
            size=PVC_SIZE_GI,
            status=constants.STATUS_BOUND,
        )
        standalone_pod = self._create_pod(standalone_pvc)
        self._verified_io(standalone_pod, "standalone", rounds=1)
        log.assertion("The new PVC image lacks the required features and is usable")
        assert get_missing_rbd_image_features(
            self.pool, standalone_pvc.get_rbd_image_name
        ) == list(
            REQUIRED_RBD_IMAGE_FEATURES
        ), "The new PVC on the test StorageClass should lack the required features"
        for image in (*images.values(), control_image):
            verify_rbd_image_repaired(self.pool, image)
        for pod, files in (
            (p0_pod, p0_files),
            (clone_pod, clone_files),
            (restore_pod, restore_files),
            (control_pod, control_files),
        ):
            self._verify_files(pod, files)
