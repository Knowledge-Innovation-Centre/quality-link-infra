# Migrating from MinIO to RustFS

MinIO's community edition is no longer maintained, so the data lake moves to [RustFS](https://github.com/rustfs/rustfs), an S3-compatible object store (Apache-2.0). This is a one-off runbook for an existing deployment. Fresh installs need none of it: they start on RustFS directly.

## How it works

RustFS can't safely open a MinIO data volume in place: its MinIO on-disk compatibility is still a preview, and RustFS itself advises against it. So the bucket is **copied over S3** from the old MinIO into RustFS. The old `minio_data` volume is only read, never changed, which makes it the backup and allows a rollback.

During the cutover, `docker-compose.yml` runs both services:

| Service  | Volume        | Role                                              |
|----------|---------------|---------------------------------------------------|
| `rustfs` | `rustfs_data` | new object store; the backend uses it (`MINIO_HOST=rustfs:9000`) |
| `minio`  | `minio_data`  | legacy, read-only source for the copy             |

Both use the same credentials: user `admin` with `MINIO_ROOT_PASSWORD` as the password (RustFS gets it as `RUSTFS_SECRET_KEY`). `.env` needs no changes.

## 1. Deploy

Deploy the commit that adds the `rustfs` service, as usual (Coolify redeploy, or `docker-compose up -d`). Wait until `rustfs` reports healthy.

From now until step 2 is done, the backend sees an empty bucket. **Older bronze snapshots and the ETER cache look missing**, so silver re-runs, datalake downloads and `eter fetch --from-cache` fail in that window. New fetches work normally. Run step 2 right away.

## 2. Copy the bucket

Open a shell in the **`rustfs`** container. The MinIO image has no `mc`, but RustFS ships its own `rc` client.

- Plain Docker Compose: `docker-compose exec rustfs sh`
- Coolify: the `rustfs` service's *Terminal* tab, or `docker exec -it <rustfs container name> sh` on the host (find the name with `docker ps | grep rustfs`).

Then run:

```sh
rc alias set old http://minio:9000 admin "$RUSTFS_SECRET_KEY"
rc alias set new http://localhost:9000 admin "$RUSTFS_SECRET_KEY"
rc bucket create --ignore-existing new/quality-link-storage
rc mirror old/quality-link-storage new/quality-link-storage
```

Replace `quality-link-storage` if `MINIO_BUCKET_NAME` is set to something else.

`rc mirror` copies only objects that are missing on the target and never overwrites anything, so objects the backend wrote to RustFS since the deploy are safe. If the copy is interrupted, run it again.

## 3. Verify the copy

```sh
rc diff -r --diff-only old/quality-link-storage new/quality-link-storage
```

- **Nothing** may be listed as `<` (only in old) or as different. If anything is, re-run `rc mirror`.
- Lines marked `>` (only in new) are objects written since the deploy. That's expected. Because of them, `rc diff` usually exits with status 1 even after a complete copy, so go by the listing, not the exit code.
- Keep the `-r`. Without it, `rc diff` compares only the top level and reports a misleadingly clean result.

For a complete picture, drop `--diff-only`. The summary line then gives the counts, for example `Summary: 1234 same, 0 different, 0 only in first, 5 only in second`.

## 4. Check the backend

From the backend container (`docker-compose exec backend …`, or its Coolify terminal):

```sh
python cli.py course silver <provider>                     # reads the latest bronze file
python cli.py eter fetch --year <YYYY> --from-cache --dry-run   # reads the ETER cache
python cli.py course fetch <provider>                      # full bronze → silver → gold run
```

Also download a bronze file from the dashboard's data-lake view.

## 5. Clean up (after a few days of normal operation)

1. Remove the `minio` service and the `minio_data:` entry under `volumes:` from `docker-compose.yml`, and the legacy notes about them in `README.md` and `CLAUDE.md`. Deploy.
2. Removing a volume from the compose file does not delete it on the server. Once you're sure you don't need the old data any more, delete it there: `docker volume ls | grep minio_data`, then `docker volume rm <name>`.

## Rollback

Any time before step 5, the old data is still intact:

1. Set the backend back to `MINIO_HOST: minio:9000` in `docker-compose.yml` and redeploy.
2. Objects written to RustFS since the deploy are not in MinIO. To keep them, copy them back first, from the `rustfs` shell: `rc mirror new/quality-link-storage old/quality-link-storage`.
