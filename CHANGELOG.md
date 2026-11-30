# Changelog

## 0.1.30 (2026-11-30)

### ⚠️ BREAKING CHANGES

* **XetoCLI.fits_explain()**: Renamed to **XetoCLI.validate()**, which runs Haxall's `xeto validate` command (Haxall 4.0.7 removed `xeto fits`). Requires Haxall 4.0.7 or later. The returned `Grid` now has one row per error or warning, with columns `id`, `level`, `slot` and `msg`, and has no rows when every record is valid
* **XetoCLI**: Removed the `docker_cli` option and the `docker/` setup. The `xeto` CLI must be installed locally and available on the system `PATH`
* **ph_to_json()**: Renamed to **ph_to_json_str()**
* **Client modules**: Moved into a `phable.client` sub-package. Imports from the top-level `phable` package are unchanged, but direct module imports must be updated:
    * `phable.haystack_client` → `phable.client.haystack`
    * `phable.haxall_client` → `phable.client.haxall`
    * `phable.auth.scram` → `phable.client.auth.scram`
    * `phable.http` → `phable.client.http`
* **Utility modules**: Moved into a `phable.utils` sub-package:
    * `phable.pandas_utils` → `phable.utils.pandas`
    * `phable.polar_utils` → `phable.utils.polars`
* **Client timeout**: Requests now time out after 30 seconds by default (previously requests never timed out). Long-running requests, such as slow `eval()` calls, may need a larger `timeout` or `timeout=None`

### Features

* **open_haystack_client()** / **open_haxall_client()** / **HaystackClient.open()** / **HaxallClient.open()**: Added `timeout` keyword argument, the maximum number of seconds to wait for a server response. Defaults to `30`; `None` disables the timeout

### Improvements

* **Authentication errors**: Clearer errors when the server does not respond with the expected SCRAM challenge, such as when a proxy or gateway intercepts the request. Error messages now include the URI, the HTTP status and the response headers, with the auth token redacted
* **Authentication errors**: When a connection error occurs and a proxy is configured, the error notes the proxy settings (credentials redacted)
* **Logging**: Connection errors during authentication and the body of failed authentication responses are now logged at `DEBUG` level
* **Performance**: Faster JSON encoding and decoding

### Bug Fixes

* **open_haystack_client()** / **open_haxall_client()**: The session is now closed when an exception is raised inside the `with` block

### Security

* **SCRAM authentication**: The client nonce is now generated with the `secrets` module instead of `random`, following RFC 5802 and Python's guidance for security-sensitive values. This is a hardening change; no practical exploit is known for previous versions
* **SCRAM authentication**: The server signature is now compared in constant time using `hmac.compare_digest`. This is a hardening change; no practical exploit is known for previous versions

### Documentation

* **HaxallClient.commit_add()** / **commit_update()** / **commit_remove()**: Note that committing through `eval()` with an Axon function may require different permissions than the commit operations
* Updated the Xeto introduction for Haxall 4.0.7 and `XetoCLI.validate()`

---

## 0.1.29 (2026-06-27)

### Bug Fixes

* **HaxallClient.file_post()** / **HaxallClient.file_put()**: Fixed a bug where decoding the response did not account for the io refactor in 0.1.28

---

## 0.1.28 (2026-06-21)

### Features

* **ph_to_zinc()** / **ph_from_zinc()**: New top-level functions to encode/decode Haystack kinds to/from Zinc
* **ph_to_json()** / **ph_from_json()**: New top-level functions to encode/decode Haystack kinds to/from JSON

### Dependencies

* Upgraded `pyarrow` from `>=17.0.0,<18` to `>=24.0.0,<25`

---

## 0.1.27 (2026-04-24)

### ⚠️ BREAKING CHANGES

* **Grid.to_pandas()** / **Grid.to_polars()**: Column `na` renamed to `val_na`
* **Grid.to_pandas()** / **Grid.to_polars()**: Raises `ValueError` when two or more columns share the same `id` value (and `col_names_as_ids=False`)

### Features

* **pandas_utils.his_long_to_wide()**: New utility to convert a Phable long-format Pandas DataFrame to wide format (experimental)
* **polar_utils.his_long_to_wide()**: New utility to convert a Phable long-format Polars DataFrame to wide format (experimental)
* **Grid.to_pandas()** / **Grid.to_polars()**: Added `col_names_as_ids` keyword argument — when `True`, uses grid column names as DataFrame `id` values instead of requiring `Ref` metadata

### Improvements

* Column `val_na` is now nullable (`None` when value is not NA, `True` when it is), consistent with `val_bool`, `val_str`, and `val_num`

---

## 0.1.26 (2026-02-07)

### ⚠️ BREAKING CHANGES

* **Grid.cols**: Now uses `list[GridCol]` dataclass instead of `list[dict[str, dict]]`
* **Grid.to_pandas()** / **Grid.to_polars()**: Only convert history grids to long format (raises `ValueError` for non-history grids)
* **Grid**: Removed methods `get_df_meta()`, `to_pandas_all()`, and `to_polars_all()`
* **Ref.__str__()**: Returns only the ID value (not display name). Access `ref.dis` directly for display name.
* **Type mappings**: Haystack Lists now map to `Sequence`, Dicts map to `Mapping` (instead of `list`/`dict`)

### Features

* **GridBuilder**: Added API for constructing grids

### Improvements

* Improved type hints using `Mapping` and `Sequence` for immutable collections
* fix: HaystackClient.about uses GET and handles dict response for nhaystack support
* test: replace skyspark dependency with haxall
