"""Classpath dependency packaging for Twister2 cluster deployment.

Packages all required classpath JARs and dependencies into a ZIP archive
for distribution to Twister2 worker nodes.  In the Java implementation,
this is handled by ``Twister2Runner.zipFilesToStage()`` and
``Twister2Runner.prepareFilesToStage()``.

Reference:
    runners/twister2/src/main/java/org/apache/beam/runners/twister2/Twister2Runner.java
    (zipFilesToStage at approximately L282-342, prepareFilesToStage at L273-275)
"""

from __future__ import annotations

import logging
import os
import tempfile
import zipfile
from pathlib import Path
from typing import Optional

from src.runner.pipeline_options import Twister2PipelineOptions

logger = logging.getLogger(__name__)


class ClasspathPackager:
    """Package classpath dependencies into a ZIP archive for deployment.

    The Java implementation scans the classpath for JAR files, filters
    out Twister2's own JARs (which are provided on the cluster), and
    creates a ZIP archive containing all remaining dependencies under
    a ``lib/`` directory.

    Args:
        options: Pipeline options containing files-to-stage and other
            packaging configuration.
    """

    def __init__(self, options: Twister2PipelineOptions) -> None:
        self.options = options

    def package_dependencies(self) -> Optional[str]:
        """Create a ZIP archive of staged dependencies.

        In the Java implementation:
        1. ``prepareFilesToStage()`` calls
           ``PipelineResources.prepareFilesForStaging(options)`` to discover
           classpath entries.
        2. ``zipFilesToStage()`` filters out Twister2 JARs, then zips
           remaining JARs into ``lib/`` inside a temp ZIP file.

        Returns:
            Path to the created ZIP file, or ``None`` if there are no
            files to stage.
        """
        files_to_stage = self.options.files_to_stage
        if not files_to_stage:
            logger.info("No files to stage for classpath packaging.")
            return None

        # Filter out Twister2 JARs (they are provided on the cluster)
        filtered = [
            f for f in files_to_stage if "/org/twister2" not in f
        ]
        logger.info(
            "Packaging %d/%d files (filtered %d Twister2 JARs).",
            len(filtered),
            len(files_to_stage),
            len(files_to_stage) - len(filtered),
        )

        if not filtered:
            logger.info("No non-Twister2 files to package.")
            return None

        return self._create_zip(filtered)

    def _create_zip(self, files: list[str]) -> str:
        """Create a ZIP archive containing the given files under ``lib/``.

        Deduplicates files by name (keeping the first occurrence) to
        avoid duplicate entries in the archive, matching the Java
        implementation's ``jarSet`` deduplication.

        Args:
            files: List of file paths to include.

        Returns:
            Path to the created ZIP file.
        """
        zip_path = os.path.join(
            tempfile.gettempdir(),
            f"twister2-{self.options.job_name}.zip",
        )

        seen_names: set[str] = set()
        packaged_count = 0

        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for file_path in files:
                name = Path(file_path).name
                if name in seen_names:
                    logger.debug(
                        "Skipping duplicate file: %s", name
                    )
                    continue
                seen_names.add(name)

                if os.path.exists(file_path):
                    zf.write(file_path, f"lib/{name}")
                    packaged_count += 1
                else:
                    logger.warning(
                        "File not found, skipping: %s", file_path
                    )

        logger.info(
            "Created classpath archive: %s (%d files).",
            zip_path,
            packaged_count,
        )
        return zip_path
