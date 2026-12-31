---
title: "FUSE Support"
sidebar_position: 7
---


# FUSE Support

When a REST catalog's storage is mounted locally through FUSE, you can
access table files through the mount. Configure the same mount on every
worker that reads or writes the table.

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `fuse.enabled` | Boolean | `false` | Whether to enable FUSE local path mapping |
| `fuse.root` | String | (none) | FUSE mounted local root path, e.g., `/mnt/fuse/warehouse` |
| `fuse.mode` | String | `pvfs` | Map logical database and table names (`pvfs`) or use the storage URI path (`raw`) |
| `fuse.validation-mode` | String | `strict` | Validation mode, one of `strict`, `warn` or `none` |

## Usage

```python
from pypaimon import CatalogFactory

catalog_options = {
    'metastore': 'rest',
    'uri': 'http://rest-server:8080',
    'warehouse': 'oss://my-catalog/',
    'token.provider': 'xxx',

    # FUSE local path configuration
    'fuse.enabled': 'true',
    'fuse.root': '/mnt/fuse/warehouse',
    'fuse.validation-mode': 'strict'
}

catalog = CatalogFactory.create(catalog_options)
```

## Validation Modes

On first access, PyPaimon checks the local path for the default database
when the catalog supplies a location. Set `fuse.validation-mode` to choose
what happens if that path is missing.

| Mode | Behavior | Use Case |
|------|----------|----------|
| `strict` | Throw exception, block operation | Production, safety first |
| `warn` | Log warning, fallback to default FileIO | Testing, compatibility first |
| `none` | Skip validation, use directly | Trusted environment, performance first |

**Note**: Configuration errors (e.g., `fuse.enabled=true` but `fuse.root` not configured) will throw exceptions directly, regardless of validation mode.

## Example Scenario

Assume you have:
- Remote storage paths use UUIDs: `oss://clg-paimon-xxx/db-xxx/tbl-xxx`
- FUSE mount: `/mnt/fuse/warehouse` (mounted to `pvfs://demo_catalog`)
- FUSE exposes logical names: `/mnt/fuse/warehouse/my_db/my_table`

```python
from pypaimon import CatalogFactory

catalog = CatalogFactory.create({
    'metastore': 'rest',
    'uri': 'http://rest-server:8080',
    'warehouse': 'oss://my-catalog/',
    'fuse.enabled': 'true',
    'fuse.root': '/mnt/fuse/warehouse',
    'fuse.validation-mode': 'none'
})

# The default pvfs mode maps this table to /mnt/fuse/warehouse/my_db/my_table.
table = catalog.get_table('my_db.my_table')
reader = table.new_read_builder().new_read()
```

## Limitations

- Only catalog-level FUSE mount is supported (single `fuse.root` configuration)
- Validation only checks if local path exists, not data consistency
- If FUSE mount becomes unavailable after validation, file operations may fail
