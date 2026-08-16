# Sisense_Dev2Prod

Python scripts to build a Sisense ElastiCube on the development server and
promote it to production once the build succeeds.

## Scripts

| Script             | Runs on | Purpose                                                                 |
| ------------------ | ------- | ----------------------------------------------------------------------- |
| `build_ec.py`      | dev     | Entry point: stages source files, builds the cube, archives what it used. |
| `functies.py`      | dev     | Shared helpers — build, export, FTP copy, and the psexec remote import.  |
| `remote_import.py` | prod    | Imports the transferred `.ecdata` into the production Sisense instance.  |

## Configuration

No credentials are stored in this repository. Every host and login is read
from the environment, and the scripts fail immediately with a clear error if
something required is missing.

| Variable            | Used for                                             |
| ------------------- | ---------------------------------------------------- |
| `PG_HOST`           | PostgreSQL source host                               |
| `PG_USER`           | PostgreSQL user                                      |
| `PG_PASSWORD`       | PostgreSQL password                                  |
| `CUBE_FTP_HOST`     | Host that receives the exported cube                 |
| `CUBE_FTP_USER`     | FTP user for the cube transfer                       |
| `CUBE_FTP_PASSWORD` | FTP password for the cube transfer                   |
| `PROD_HOST`         | Production Sisense box driven over psexec            |
| `PROD_USER`         | Windows user for the psexec remote import            |
| `PROD_PASSWORD`     | Windows password for the psexec remote import        |

Set them in the shell or the scheduled-task definition, for example:

```bash
export PG_HOST=dev-db.internal
export PG_USER=sisense
export PG_PASSWORD='…'
export CUBE_FTP_HOST=prod-sisense.internal
export CUBE_FTP_USER=cubedata
export CUBE_FTP_PASSWORD='…'
export PROD_HOST=prod-sisense.internal
export PROD_USER=svc_sisense
export PROD_PASSWORD='…'

python build_ec.py
```

Never commit a file containing real values — `.gitignore` excludes `.env` and
`*.env` for that reason.

## Requirements

- Python 3
- `psycopg2`
- Sisense Prism CLI (`psm`) on the dev host
- `ncftpput` for the transfer and PsTools (`psexec`) for the remote import

## Notes

- `psexec -p` places the production password in the process arguments on the
  remote host. A stored credential or a scheduled task running under the
  service account avoids that; worth doing if this ever leaves internal use.
- The `psm ecube export` batch line has an unbalanced quote around its `path=`
  argument that predates this cleanup. It has been left as-is because the
  behaviour could not be tested here — verify it against a real Prism install
  before relying on the export path.
