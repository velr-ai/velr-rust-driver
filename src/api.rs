// GENERATED FILE - DO NOT EDIT BY HAND.
// Source of truth: rust/velr-ffi/src/ffi_c.rs
// Edit the FFI source, then regenerate with: cargo run -p xtask -- gen-sys

#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![allow(dead_code)]
use libloading::{Library, Symbol};
use std::os::raw::{c_char, c_int, c_void};
use crate::sys::*;
#[cfg(feature = "arrow-ipc")]
use arrow2::ffi::{ArrowArray, ArrowSchema};
pub struct Api {
    pub velr_string_free: unsafe extern "C" fn(*mut c_char),
    pub velr_error_details_json: Option<
        unsafe extern "C" fn(*const c_char) -> *mut c_char,
    >,
    pub velr_query_control_new: Option<
        unsafe extern "C" fn(u64) -> *mut velr_query_control,
    >,
    pub velr_query_control_cancel: Option<
        unsafe extern "C" fn(*const velr_query_control),
    >,
    pub velr_query_control_status: Option<
        unsafe extern "C" fn(*const velr_query_control) -> velr_code,
    >,
    pub velr_query_control_free: Option<unsafe extern "C" fn(*mut velr_query_control)>,
    pub velr_open: unsafe extern "C" fn(
        *const c_char,
        *mut *mut velr_db,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_open_with_extensions: Option<
        unsafe extern "C" fn(
            *const c_char,
            *const velr_extension_config,
            usize,
            *mut *mut velr_db,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_open_with_busy_timeout: unsafe extern "C" fn(
        *const c_char,
        *const velr_extension_config,
        usize,
        i32,
        *mut *mut velr_db,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_open_existing_readonly_with_extensions: unsafe extern "C" fn(
        *const c_char,
        *const velr_extension_config,
        usize,
        *mut *mut velr_db,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_create: Option<
        unsafe extern "C" fn(
            *const c_char,
            *const *const c_char,
            usize,
            *mut *mut velr_db,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_inline_edge_properties_json: Option<
        unsafe extern "C" fn(
            *mut velr_db,
            *mut *mut c_char,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_open_existing_readonly: Option<
        unsafe extern "C" fn(
            *const c_char,
            *mut *mut velr_db,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_close: unsafe extern "C" fn(*mut velr_db),
    pub velr_register_vector_embedder: unsafe extern "C" fn(
        *mut velr_db,
        velr_strview,
        Option<velr_vector_embedder_callback>,
        *mut c_void,
        Option<velr_vector_embedder_free_callback>,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_new: unsafe extern "C" fn() -> *mut velr_query_params,
    pub velr_query_params_free: unsafe extern "C" fn(*mut velr_query_params),
    pub velr_query_param_row_map_required_columns: unsafe extern "C" fn(
        velr_strview,
        velr_strview,
        *mut *mut c_char,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_null: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_bool: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        c_int,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_i64: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        i64,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_f64: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        f64,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_text: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        velr_strview,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_temporal: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        u32,
        velr_strview,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_cad: Option<
        unsafe extern "C" fn(
            *mut velr_query_params,
            velr_strview,
            velr_strview,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_query_params_set_json: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        velr_strview,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_row_maps: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        usize,
        *const velr_param_map_entry,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_row_map_columns: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        usize,
        *const velr_strview,
        usize,
        *const velr_cell,
        *const u8,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_row_map_packed_columns: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        usize,
        *const velr_strview,
        usize,
        *const velr_cell_type,
        *const i64,
        *const f64,
        *const usize,
        *const usize,
        *const u8,
        usize,
        *const u8,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_row_map_packed_columns_u32: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        usize,
        *const velr_strview,
        usize,
        *const velr_cell_type,
        *const i64,
        *const f64,
        *const u32,
        *const u32,
        *const u8,
        usize,
        *const u8,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_row_map_packed_columns_u8_u32: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        usize,
        *const velr_strview,
        usize,
        *const u8,
        *const i64,
        *const f64,
        *const u32,
        *const u32,
        *const u8,
        usize,
        *const u8,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_query_params_set_row_map_packed_columns_u8_u32_v2: unsafe extern "C" fn(
        *mut velr_query_params,
        velr_strview,
        usize,
        *const velr_strview,
        usize,
        *const u8,
        *const i64,
        *const f64,
        *const u32,
        *const u32,
        *const u8,
        usize,
        *const u8,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_schema_version: Option<
        unsafe extern "C" fn(*mut velr_db, *mut i32, *mut *mut c_char) -> velr_code,
    >,
    pub velr_temp_storage_bytes: Option<
        unsafe extern "C" fn(*mut velr_db, *mut u64, *mut *mut c_char) -> velr_code,
    >,
    pub velr_current_schema_version: Option<
        unsafe extern "C" fn(*mut velr_db, *mut i32, *mut *mut c_char) -> velr_code,
    >,
    pub velr_needs_migration: Option<
        unsafe extern "C" fn(*mut velr_db, *mut c_int, *mut *mut c_char) -> velr_code,
    >,
    pub velr_migrate: Option<
        unsafe extern "C" fn(
            *mut velr_db,
            *mut velr_migration_report,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_vacuum: Option<
        unsafe extern "C" fn(*mut velr_db, *mut *mut c_char) -> velr_code,
    >,
    pub velr_migration_report_clear: Option<
        unsafe extern "C" fn(*mut velr_migration_report),
    >,
    pub velr_exec_start: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *mut *mut velr_stream,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_exec_start_with_options: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const velr_query_options,
        *mut *mut velr_stream,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_exec_start_with_control: Option<
        unsafe extern "C" fn(
            *mut velr_db,
            *const c_char,
            *const velr_query_options,
            *const velr_query_control,
            *mut *mut velr_stream,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_run: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_run_with_options: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const velr_query_options,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_run_with_control: Option<
        unsafe extern "C" fn(
            *mut velr_db,
            *const c_char,
            *const velr_query_options,
            *const velr_query_control,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_exec_close: unsafe extern "C" fn(*mut velr_stream),
    pub velr_stream_next_table: unsafe extern "C" fn(
        *mut velr_stream,
        *mut *mut velr_table,
        *mut c_int,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_explain: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *mut *mut velr_explain_trace,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_explain_with_params: Option<
        unsafe extern "C" fn(
            *mut velr_db,
            *const c_char,
            *const velr_query_params,
            *mut *mut velr_explain_trace,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_explain_analyze: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *mut *mut velr_explain_trace,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_explain: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *mut *mut velr_explain_trace,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_explain_analyze: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *mut *mut velr_explain_trace,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_explain_trace_close: unsafe extern "C" fn(*mut velr_explain_trace),
    pub velr_explain_trace_plan_count: unsafe extern "C" fn(
        *mut velr_explain_trace,
    ) -> usize,
    pub velr_explain_trace_plan_meta: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
        *mut velr_explain_plan_meta,
    ) -> velr_code,
    pub velr_explain_trace_step_count: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
    ) -> usize,
    pub velr_explain_trace_step_meta: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
        usize,
        *mut velr_explain_step_meta,
    ) -> velr_code,
    pub velr_explain_trace_statement_count: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
        usize,
    ) -> usize,
    pub velr_explain_trace_statement_meta: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
        usize,
        usize,
        *mut velr_explain_stmt_meta,
    ) -> velr_code,
    pub velr_explain_trace_sqlite_plan_count: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
        usize,
        usize,
    ) -> usize,
    pub velr_explain_trace_sqlite_plan_detail: unsafe extern "C" fn(
        *mut velr_explain_trace,
        usize,
        usize,
        usize,
        usize,
        *mut velr_strview,
    ) -> velr_code,
    pub velr_explain_trace_compact_len: unsafe extern "C" fn(
        *mut velr_explain_trace,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_explain_trace_compact_write: unsafe extern "C" fn(
        *mut velr_explain_trace,
        *mut u8,
        usize,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_explain_trace_compact_malloc: unsafe extern "C" fn(
        *mut velr_explain_trace,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_exec_one: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *mut *mut velr_table,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_exec_one_with_options: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const velr_query_options,
        *mut *mut velr_table,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_exec_one_with_control: Option<
        unsafe extern "C" fn(
            *mut velr_db,
            *const c_char,
            *const velr_query_options,
            *const velr_query_control,
            *mut *mut velr_table,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_table_close: unsafe extern "C" fn(*mut velr_table),
    pub velr_table_column_count: unsafe extern "C" fn(*mut velr_table) -> usize,
    pub velr_table_column_name: unsafe extern "C" fn(
        *mut velr_table,
        usize,
        *mut *const u8,
        *mut usize,
    ) -> velr_code,
    pub velr_table_rows_open: unsafe extern "C" fn(
        *mut velr_table,
        *mut *mut velr_rows,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_rows_close: unsafe extern "C" fn(*mut velr_rows),
    pub velr_table_json_rows_malloc: unsafe extern "C" fn(
        *mut velr_table,
        c_int,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_table_json_rows_with_options_malloc: unsafe extern "C" fn(
        *mut velr_table,
        c_int,
        *const usize,
        usize,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_table_python_rows_malloc: unsafe extern "C" fn(
        *mut velr_table,
        c_int,
        *const usize,
        usize,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_table_python_rows_with_paths_malloc: unsafe extern "C" fn(
        *mut velr_table,
        *const usize,
        usize,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_table_python_rows_with_sparse_paths_malloc: unsafe extern "C" fn(
        *mut velr_table,
        *const usize,
        usize,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_table_python_rows_with_numeric_prefix_malloc: unsafe extern "C" fn(
        *mut velr_table,
        *const usize,
        usize,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_rows_next: unsafe extern "C" fn(
        *mut velr_rows,
        *mut velr_cell,
        usize,
        *mut usize,
        *mut *mut c_char,
    ) -> c_int,
    pub velr_cad_geometry_revision: Option<unsafe extern "C" fn() -> u32>,
    pub velr_rows_next_with_cad: Option<
        unsafe extern "C" fn(
            *mut velr_rows,
            *mut velr_cell,
            usize,
            *mut u8,
            *mut usize,
            *mut *mut c_char,
        ) -> c_int,
    >,
    pub velr_rows_next_batch: unsafe extern "C" fn(
        *mut velr_rows,
        *mut velr_cell,
        usize,
        usize,
        *mut usize,
        *mut usize,
        *mut *mut c_char,
    ) -> c_int,
    pub velr_tx_begin: unsafe extern "C" fn(
        *mut velr_db,
        *mut *mut velr_tx,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_commit: unsafe extern "C" fn(
        *mut velr_tx,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_rollback: unsafe extern "C" fn(
        *mut velr_tx,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_close: unsafe extern "C" fn(*mut velr_tx),
    pub velr_tx_exec_start: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *mut *mut velr_stream_tx,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_exec_start_with_options: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *const velr_query_options,
        *mut *mut velr_stream_tx,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_exec_start_with_control: Option<
        unsafe extern "C" fn(
            *mut velr_tx,
            *const c_char,
            *const velr_query_options,
            *const velr_query_control,
            *mut *mut velr_stream_tx,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_tx_run: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_run_with_options: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *const velr_query_options,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_run_with_control: Option<
        unsafe extern "C" fn(
            *mut velr_tx,
            *const c_char,
            *const velr_query_options,
            *const velr_query_control,
            *mut *mut c_char,
        ) -> velr_code,
    >,
    pub velr_exec_tx_close: unsafe extern "C" fn(*mut velr_stream_tx),
    pub velr_stream_tx_next_table: unsafe extern "C" fn(
        *mut velr_stream_tx,
        *mut *mut velr_table,
        *mut c_int,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_savepoint: unsafe extern "C" fn(
        *mut velr_tx,
        *mut *mut velr_sp,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_sp_release: unsafe extern "C" fn(
        *mut velr_sp,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_sp_rollback: unsafe extern "C" fn(
        *mut velr_sp,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_sp_close: unsafe extern "C" fn(*mut velr_sp),
    pub velr_tx_savepoint_named: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *mut *mut velr_sp,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_rollback_to: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_table_ipc_file_len: unsafe extern "C" fn(
        *mut velr_table,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_table_ipc_file_write: unsafe extern "C" fn(
        *mut velr_table,
        *mut u8,
        usize,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_free: unsafe extern "C" fn(*mut u8, usize),
    #[cfg(feature = "arrow-ipc")]
    pub velr_table_ipc_file_malloc: unsafe extern "C" fn(
        *mut velr_table,
        *mut *mut u8,
        *mut usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_bind_cells: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const velr_strview,
        usize,
        *const velr_cell,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    pub velr_tx_bind_cells: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *const velr_strview,
        usize,
        *const velr_cell,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_bind_arrow: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const *const ArrowSchema,
        *const *const ArrowArray,
        *const velr_strview,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_tx_bind_arrow: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *const *const ArrowSchema,
        *const *const ArrowArray,
        *const velr_strview,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_bind_arrow_chunks: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const velr_arrow_chunks,
        *const velr_strview,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_tx_bind_arrow_chunks: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *const velr_arrow_chunks,
        *const velr_strview,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_bind_arrow_ipc: unsafe extern "C" fn(
        *mut velr_db,
        *const c_char,
        *const u8,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
    #[cfg(feature = "arrow-ipc")]
    pub velr_tx_bind_arrow_ipc: unsafe extern "C" fn(
        *mut velr_tx,
        *const c_char,
        *const u8,
        usize,
        *mut *mut c_char,
    ) -> velr_code,
}
impl Api {
    pub unsafe fn load(lib: &Library) -> Result<Self, libloading::Error> {
        unsafe fn get<T: Copy>(
            lib: &Library,
            name: &'static [u8],
        ) -> Result<T, libloading::Error> {
            let sym: Symbol<T> = lib.get::<T>(name)?;
            Ok(*sym)
        }
        unsafe fn get_optional<T: Copy>(
            lib: &Library,
            name: &'static [u8],
        ) -> Option<T> {
            lib.get::<T>(name).ok().map(|sym| *sym)
        }
        Ok(Self {
            velr_string_free: get(
                lib,
                concat!(stringify!(velr_string_free), "\0").as_bytes(),
            )?,
            velr_error_details_json: get_optional(
                lib,
                concat!(stringify!(velr_error_details_json), "\0").as_bytes(),
            ),
            velr_query_control_new: get_optional(
                lib,
                concat!(stringify!(velr_query_control_new), "\0").as_bytes(),
            ),
            velr_query_control_cancel: get_optional(
                lib,
                concat!(stringify!(velr_query_control_cancel), "\0").as_bytes(),
            ),
            velr_query_control_status: get_optional(
                lib,
                concat!(stringify!(velr_query_control_status), "\0").as_bytes(),
            ),
            velr_query_control_free: get_optional(
                lib,
                concat!(stringify!(velr_query_control_free), "\0").as_bytes(),
            ),
            velr_open: get(lib, concat!(stringify!(velr_open), "\0").as_bytes())?,
            velr_open_with_extensions: get_optional(
                lib,
                concat!(stringify!(velr_open_with_extensions), "\0").as_bytes(),
            ),
            velr_open_with_busy_timeout: get(
                lib,
                concat!(stringify!(velr_open_with_busy_timeout), "\0").as_bytes(),
            )?,
            velr_open_existing_readonly_with_extensions: get(
                lib,
                concat!(stringify!(velr_open_existing_readonly_with_extensions), "\0")
                    .as_bytes(),
            )?,
            velr_create: get_optional(
                lib,
                concat!(stringify!(velr_create), "\0").as_bytes(),
            ),
            velr_inline_edge_properties_json: get_optional(
                lib,
                concat!(stringify!(velr_inline_edge_properties_json), "\0").as_bytes(),
            ),
            velr_open_existing_readonly: get_optional(
                lib,
                concat!(stringify!(velr_open_existing_readonly), "\0").as_bytes(),
            ),
            velr_close: get(lib, concat!(stringify!(velr_close), "\0").as_bytes())?,
            velr_register_vector_embedder: get(
                lib,
                concat!(stringify!(velr_register_vector_embedder), "\0").as_bytes(),
            )?,
            velr_query_params_new: get(
                lib,
                concat!(stringify!(velr_query_params_new), "\0").as_bytes(),
            )?,
            velr_query_params_free: get(
                lib,
                concat!(stringify!(velr_query_params_free), "\0").as_bytes(),
            )?,
            velr_query_param_row_map_required_columns: get(
                lib,
                concat!(stringify!(velr_query_param_row_map_required_columns), "\0")
                    .as_bytes(),
            )?,
            velr_query_params_set_null: get(
                lib,
                concat!(stringify!(velr_query_params_set_null), "\0").as_bytes(),
            )?,
            velr_query_params_set_bool: get(
                lib,
                concat!(stringify!(velr_query_params_set_bool), "\0").as_bytes(),
            )?,
            velr_query_params_set_i64: get(
                lib,
                concat!(stringify!(velr_query_params_set_i64), "\0").as_bytes(),
            )?,
            velr_query_params_set_f64: get(
                lib,
                concat!(stringify!(velr_query_params_set_f64), "\0").as_bytes(),
            )?,
            velr_query_params_set_text: get(
                lib,
                concat!(stringify!(velr_query_params_set_text), "\0").as_bytes(),
            )?,
            velr_query_params_set_temporal: get(
                lib,
                concat!(stringify!(velr_query_params_set_temporal), "\0").as_bytes(),
            )?,
            velr_query_params_set_cad: get_optional(
                lib,
                concat!(stringify!(velr_query_params_set_cad), "\0").as_bytes(),
            ),
            velr_query_params_set_json: get(
                lib,
                concat!(stringify!(velr_query_params_set_json), "\0").as_bytes(),
            )?,
            velr_query_params_set_row_maps: get(
                lib,
                concat!(stringify!(velr_query_params_set_row_maps), "\0").as_bytes(),
            )?,
            velr_query_params_set_row_map_columns: get(
                lib,
                concat!(stringify!(velr_query_params_set_row_map_columns), "\0")
                    .as_bytes(),
            )?,
            velr_query_params_set_row_map_packed_columns: get(
                lib,
                concat!(stringify!(velr_query_params_set_row_map_packed_columns), "\0")
                    .as_bytes(),
            )?,
            velr_query_params_set_row_map_packed_columns_u32: get(
                lib,
                concat!(
                    stringify!(velr_query_params_set_row_map_packed_columns_u32), "\0"
                )
                    .as_bytes(),
            )?,
            velr_query_params_set_row_map_packed_columns_u8_u32: get(
                lib,
                concat!(
                    stringify!(velr_query_params_set_row_map_packed_columns_u8_u32), "\0"
                )
                    .as_bytes(),
            )?,
            velr_query_params_set_row_map_packed_columns_u8_u32_v2: get(
                lib,
                concat!(
                    stringify!(velr_query_params_set_row_map_packed_columns_u8_u32_v2),
                    "\0"
                )
                    .as_bytes(),
            )?,
            velr_schema_version: get_optional(
                lib,
                concat!(stringify!(velr_schema_version), "\0").as_bytes(),
            ),
            velr_temp_storage_bytes: get_optional(
                lib,
                concat!(stringify!(velr_temp_storage_bytes), "\0").as_bytes(),
            ),
            velr_current_schema_version: get_optional(
                lib,
                concat!(stringify!(velr_current_schema_version), "\0").as_bytes(),
            ),
            velr_needs_migration: get_optional(
                lib,
                concat!(stringify!(velr_needs_migration), "\0").as_bytes(),
            ),
            velr_migrate: get_optional(
                lib,
                concat!(stringify!(velr_migrate), "\0").as_bytes(),
            ),
            velr_vacuum: get_optional(
                lib,
                concat!(stringify!(velr_vacuum), "\0").as_bytes(),
            ),
            velr_migration_report_clear: get_optional(
                lib,
                concat!(stringify!(velr_migration_report_clear), "\0").as_bytes(),
            ),
            velr_exec_start: get(
                lib,
                concat!(stringify!(velr_exec_start), "\0").as_bytes(),
            )?,
            velr_exec_start_with_options: get(
                lib,
                concat!(stringify!(velr_exec_start_with_options), "\0").as_bytes(),
            )?,
            velr_exec_start_with_control: get_optional(
                lib,
                concat!(stringify!(velr_exec_start_with_control), "\0").as_bytes(),
            ),
            velr_run: get(lib, concat!(stringify!(velr_run), "\0").as_bytes())?,
            velr_run_with_options: get(
                lib,
                concat!(stringify!(velr_run_with_options), "\0").as_bytes(),
            )?,
            velr_run_with_control: get_optional(
                lib,
                concat!(stringify!(velr_run_with_control), "\0").as_bytes(),
            ),
            velr_exec_close: get(
                lib,
                concat!(stringify!(velr_exec_close), "\0").as_bytes(),
            )?,
            velr_stream_next_table: get(
                lib,
                concat!(stringify!(velr_stream_next_table), "\0").as_bytes(),
            )?,
            velr_explain: get(lib, concat!(stringify!(velr_explain), "\0").as_bytes())?,
            velr_explain_with_params: get_optional(
                lib,
                concat!(stringify!(velr_explain_with_params), "\0").as_bytes(),
            ),
            velr_explain_analyze: get(
                lib,
                concat!(stringify!(velr_explain_analyze), "\0").as_bytes(),
            )?,
            velr_tx_explain: get(
                lib,
                concat!(stringify!(velr_tx_explain), "\0").as_bytes(),
            )?,
            velr_tx_explain_analyze: get(
                lib,
                concat!(stringify!(velr_tx_explain_analyze), "\0").as_bytes(),
            )?,
            velr_explain_trace_close: get(
                lib,
                concat!(stringify!(velr_explain_trace_close), "\0").as_bytes(),
            )?,
            velr_explain_trace_plan_count: get(
                lib,
                concat!(stringify!(velr_explain_trace_plan_count), "\0").as_bytes(),
            )?,
            velr_explain_trace_plan_meta: get(
                lib,
                concat!(stringify!(velr_explain_trace_plan_meta), "\0").as_bytes(),
            )?,
            velr_explain_trace_step_count: get(
                lib,
                concat!(stringify!(velr_explain_trace_step_count), "\0").as_bytes(),
            )?,
            velr_explain_trace_step_meta: get(
                lib,
                concat!(stringify!(velr_explain_trace_step_meta), "\0").as_bytes(),
            )?,
            velr_explain_trace_statement_count: get(
                lib,
                concat!(stringify!(velr_explain_trace_statement_count), "\0").as_bytes(),
            )?,
            velr_explain_trace_statement_meta: get(
                lib,
                concat!(stringify!(velr_explain_trace_statement_meta), "\0").as_bytes(),
            )?,
            velr_explain_trace_sqlite_plan_count: get(
                lib,
                concat!(stringify!(velr_explain_trace_sqlite_plan_count), "\0")
                    .as_bytes(),
            )?,
            velr_explain_trace_sqlite_plan_detail: get(
                lib,
                concat!(stringify!(velr_explain_trace_sqlite_plan_detail), "\0")
                    .as_bytes(),
            )?,
            velr_explain_trace_compact_len: get(
                lib,
                concat!(stringify!(velr_explain_trace_compact_len), "\0").as_bytes(),
            )?,
            velr_explain_trace_compact_write: get(
                lib,
                concat!(stringify!(velr_explain_trace_compact_write), "\0").as_bytes(),
            )?,
            velr_explain_trace_compact_malloc: get(
                lib,
                concat!(stringify!(velr_explain_trace_compact_malloc), "\0").as_bytes(),
            )?,
            velr_exec_one: get(
                lib,
                concat!(stringify!(velr_exec_one), "\0").as_bytes(),
            )?,
            velr_exec_one_with_options: get(
                lib,
                concat!(stringify!(velr_exec_one_with_options), "\0").as_bytes(),
            )?,
            velr_exec_one_with_control: get_optional(
                lib,
                concat!(stringify!(velr_exec_one_with_control), "\0").as_bytes(),
            ),
            velr_table_close: get(
                lib,
                concat!(stringify!(velr_table_close), "\0").as_bytes(),
            )?,
            velr_table_column_count: get(
                lib,
                concat!(stringify!(velr_table_column_count), "\0").as_bytes(),
            )?,
            velr_table_column_name: get(
                lib,
                concat!(stringify!(velr_table_column_name), "\0").as_bytes(),
            )?,
            velr_table_rows_open: get(
                lib,
                concat!(stringify!(velr_table_rows_open), "\0").as_bytes(),
            )?,
            velr_rows_close: get(
                lib,
                concat!(stringify!(velr_rows_close), "\0").as_bytes(),
            )?,
            velr_table_json_rows_malloc: get(
                lib,
                concat!(stringify!(velr_table_json_rows_malloc), "\0").as_bytes(),
            )?,
            velr_table_json_rows_with_options_malloc: get(
                lib,
                concat!(stringify!(velr_table_json_rows_with_options_malloc), "\0")
                    .as_bytes(),
            )?,
            velr_table_python_rows_malloc: get(
                lib,
                concat!(stringify!(velr_table_python_rows_malloc), "\0").as_bytes(),
            )?,
            velr_table_python_rows_with_paths_malloc: get(
                lib,
                concat!(stringify!(velr_table_python_rows_with_paths_malloc), "\0")
                    .as_bytes(),
            )?,
            velr_table_python_rows_with_sparse_paths_malloc: get(
                lib,
                concat!(
                    stringify!(velr_table_python_rows_with_sparse_paths_malloc), "\0"
                )
                    .as_bytes(),
            )?,
            velr_table_python_rows_with_numeric_prefix_malloc: get(
                lib,
                concat!(
                    stringify!(velr_table_python_rows_with_numeric_prefix_malloc), "\0"
                )
                    .as_bytes(),
            )?,
            velr_rows_next: get(
                lib,
                concat!(stringify!(velr_rows_next), "\0").as_bytes(),
            )?,
            velr_cad_geometry_revision: get_optional(
                lib,
                concat!(stringify!(velr_cad_geometry_revision), "\0").as_bytes(),
            ),
            velr_rows_next_with_cad: get_optional(
                lib,
                concat!(stringify!(velr_rows_next_with_cad), "\0").as_bytes(),
            ),
            velr_rows_next_batch: get(
                lib,
                concat!(stringify!(velr_rows_next_batch), "\0").as_bytes(),
            )?,
            velr_tx_begin: get(
                lib,
                concat!(stringify!(velr_tx_begin), "\0").as_bytes(),
            )?,
            velr_tx_commit: get(
                lib,
                concat!(stringify!(velr_tx_commit), "\0").as_bytes(),
            )?,
            velr_tx_rollback: get(
                lib,
                concat!(stringify!(velr_tx_rollback), "\0").as_bytes(),
            )?,
            velr_tx_close: get(
                lib,
                concat!(stringify!(velr_tx_close), "\0").as_bytes(),
            )?,
            velr_tx_exec_start: get(
                lib,
                concat!(stringify!(velr_tx_exec_start), "\0").as_bytes(),
            )?,
            velr_tx_exec_start_with_options: get(
                lib,
                concat!(stringify!(velr_tx_exec_start_with_options), "\0").as_bytes(),
            )?,
            velr_tx_exec_start_with_control: get_optional(
                lib,
                concat!(stringify!(velr_tx_exec_start_with_control), "\0").as_bytes(),
            ),
            velr_tx_run: get(lib, concat!(stringify!(velr_tx_run), "\0").as_bytes())?,
            velr_tx_run_with_options: get(
                lib,
                concat!(stringify!(velr_tx_run_with_options), "\0").as_bytes(),
            )?,
            velr_tx_run_with_control: get_optional(
                lib,
                concat!(stringify!(velr_tx_run_with_control), "\0").as_bytes(),
            ),
            velr_exec_tx_close: get(
                lib,
                concat!(stringify!(velr_exec_tx_close), "\0").as_bytes(),
            )?,
            velr_stream_tx_next_table: get(
                lib,
                concat!(stringify!(velr_stream_tx_next_table), "\0").as_bytes(),
            )?,
            velr_tx_savepoint: get(
                lib,
                concat!(stringify!(velr_tx_savepoint), "\0").as_bytes(),
            )?,
            velr_sp_release: get(
                lib,
                concat!(stringify!(velr_sp_release), "\0").as_bytes(),
            )?,
            velr_sp_rollback: get(
                lib,
                concat!(stringify!(velr_sp_rollback), "\0").as_bytes(),
            )?,
            velr_sp_close: get(
                lib,
                concat!(stringify!(velr_sp_close), "\0").as_bytes(),
            )?,
            velr_tx_savepoint_named: get(
                lib,
                concat!(stringify!(velr_tx_savepoint_named), "\0").as_bytes(),
            )?,
            velr_tx_rollback_to: get(
                lib,
                concat!(stringify!(velr_tx_rollback_to), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_table_ipc_file_len: get(
                lib,
                concat!(stringify!(velr_table_ipc_file_len), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_table_ipc_file_write: get(
                lib,
                concat!(stringify!(velr_table_ipc_file_write), "\0").as_bytes(),
            )?,
            velr_free: get(lib, concat!(stringify!(velr_free), "\0").as_bytes())?,
            #[cfg(feature = "arrow-ipc")]
            velr_table_ipc_file_malloc: get(
                lib,
                concat!(stringify!(velr_table_ipc_file_malloc), "\0").as_bytes(),
            )?,
            velr_bind_cells: get(
                lib,
                concat!(stringify!(velr_bind_cells), "\0").as_bytes(),
            )?,
            velr_tx_bind_cells: get(
                lib,
                concat!(stringify!(velr_tx_bind_cells), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_bind_arrow: get(
                lib,
                concat!(stringify!(velr_bind_arrow), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_tx_bind_arrow: get(
                lib,
                concat!(stringify!(velr_tx_bind_arrow), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_bind_arrow_chunks: get(
                lib,
                concat!(stringify!(velr_bind_arrow_chunks), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_tx_bind_arrow_chunks: get(
                lib,
                concat!(stringify!(velr_tx_bind_arrow_chunks), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_bind_arrow_ipc: get(
                lib,
                concat!(stringify!(velr_bind_arrow_ipc), "\0").as_bytes(),
            )?,
            #[cfg(feature = "arrow-ipc")]
            velr_tx_bind_arrow_ipc: get(
                lib,
                concat!(stringify!(velr_tx_bind_arrow_ipc), "\0").as_bytes(),
            )?,
        })
    }
}
