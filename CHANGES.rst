..
    SPDX-FileCopyrightText: 2018, 2019, 2020 Esteban J. G. Gabancho.
    SPDX-FileCopyrightText: 2024-2026 Graz University of Technology.
    SPDX-FileCopyrightText: 2026 TU Wien.
    SPDX-FileCopyrightText: 2026 KTH Royal Institute of Technology.
    SPDX-License-Identifier: MIT

Changes
=======

Version v6.1.1 (released 2026-12-08)

- build: bump min required Python to 3.11
- fix: set filename for inline files
- tests: enable CI on maint and feature branches

Version v6.1.0 (released 2026-10-12)

- feat: add cli to create S3 buckets and cert bundle config

Version v6.0.3 (released 2026-09-17)

- fix(tests): changed minio to rustfs

Version v6.0.2 (released 2026-07-17)

- fix: add cache-control for s3 presigned urls
- fix(cache): mark restricted files as no-cache for cache-control

Version v6.0.1 (released 2026-07-16)

- tests: added duplicated multipart abort test
- revert: removed multipart_upload_exists
- fix: handle NoSuchUpload gracefully when aborting multipart upload
- chore(setup): migrate from setuptools to hatchling
- chore(cleanup): remove outdated and unnecessary file

Version v6.0.0 (released 2026-06-16)

- chore(setup): bump dependencies
- chore(git-blame): ignore the SPDX license header commit
- chore(licenses): update license headers to use SPDX

Version v5.0.0 (released 2026-05-28)

- chore(setup): bump dependencies

Version v4.0.0 (released 2026-01-29)

- chore(setup): bump dependencies

Version 3.0.2 (released 2025-08-04)

- multipart: fix handling of multipart uploads with >1000 parts

Version 3.0.1 (released 2025-07-18)

- multipart: fix upload complete etag on ceph

Version 3.0.0 (released 2025-06-01)

- Bump S3FS version (async) and update tests
- Remove deprecated configuration variables
- Adapt multipart to work with async S3FS methods
- Fix copy return value

Version 2.1.0 (released 2025-05-21)

- Adds multipart upload mechanism
- Fix tests

Version 2.0.1 (released 2025-03-26)

- Add configuration variable to allow extra configuration for S3FS. (closes #35)

Version 2.0.0 (release 2024-12-10)

- filename: replace encoding/decoding
- setup: bump major dependencies

Version 1.0.7 (release 2024-11-30)

- setup: change to reusable workflows
- setup: pin dependencies
- Update GitHub Actions versions
- Update Python versions in workflows
- remove future imports
- Update dependencies and fix import in conftest.py
- global: fix revision id due to rebase
- fix docs compatibilty problem with Sphinx>=5.0.0
- global: clean test infrastructure
- add .git-blame-ignore-revs
- migrate to use black as opinionated auto formater
- migrate setup.py to setup.cfg
- global: fix ci

Version 1.0.6 (released 2021-10-21)

- Unpin boto3 and s3fs

Version 1.0.5 (released 2021-10-20)

- Bump versions to support Flask v2.

Version 1.0.4 (released 2021-07-30)

- Fix number of parts calculations.
- Removed Python 2.7 support.

Version 1.0.3 (released 2020-04-25)

- Allow for dynamic part size for multipart uploads.
- Adds new configuration variables to define default part size and maximum
  number of parts.

Version 1.0.2 (released 2020-02-17)

- Fixes typos on configuration variables and cached properties.
- Adds AWS region name and signature version to configuration.

Version 1.0.1 (released 2019-01-23)

- New configuration variable for URL expiration.
- Enhances file serving.
- Unpins Boto3 library.
- Fixes test suit configuration.

Version 1.0.0 (released 2018-09-19)

- Initial public release.
