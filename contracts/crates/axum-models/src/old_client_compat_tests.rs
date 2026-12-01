//! Payloads from released clients, which still send big instance keys as `null`.

use serde_json::{Value, json};

use crate::{
    ComputeModel, InstanceSpecsModel, PatchManifestArgs, RegisterComputeClusterManifestArgs,
    StartComputeClusterArgs,
};

fn base_args(instance: Value) -> Value {
    let mut body = json!({
        "storage": null,
        "cluster_size": 2,
        "mode": "proxy",
        "python_version": {"major": 3, "minor": 12, "patch": 0},
        "polars_version": "1.30.0",
        "labels": null,
        "log_level": "Info",
        "idle_timeout_mins": null,
        "requirements_txt": null,
    });
    body.as_object_mut()
        .unwrap()
        .extend(instance.as_object().unwrap().clone());
    body
}

fn old_client_instance_type() -> Value {
    json!({
        "instance_type": {"standard": "m6i.large", "big": null},
        "big_instance_storage": null,
    })
}

fn with_name(mut body: Value) -> Value {
    body["name"] = json!("manifest");
    body
}

#[test]
fn start_args_accept_old_client_nulls() {
    let args: StartComputeClusterArgs =
        serde_json::from_value(base_args(old_client_instance_type())).unwrap();
    assert!(matches!(
        args.instance,
        InstanceSpecsModel::InstanceType { ref standard, .. } if standard == "m6i.large"
    ));
}

#[test]
fn start_args_accept_missing_keys() {
    let body = base_args(json!({"instance_type": {"standard": "m6i.large"}}));
    serde_json::from_value::<StartComputeClusterArgs>(body).unwrap();
}

#[test]
fn specs_accept_null_multiplier() {
    let body = base_args(json!({
        "specs": {
            "cpus": 4,
            "ram_gb": 16,
            "cpu_architectures": ["X86_64"],
            "multiplier": null,
        },
    }));
    serde_json::from_value::<StartComputeClusterArgs>(body).unwrap();
}

#[test]
fn register_manifest_accepts_old_client_nulls() {
    let body = with_name(base_args(old_client_instance_type()));
    serde_json::from_value::<RegisterComputeClusterManifestArgs>(body).unwrap();
}

#[test]
fn patch_manifest_accepts_old_client_nulls() {
    let mut body = with_name(base_args(old_client_instance_type()));
    body.as_object_mut().unwrap().remove("labels");
    serde_json::from_value::<PatchManifestArgs>(body).unwrap();
}

#[test]
fn serialized_models_have_no_big_fields() {
    let instance = serde_json::to_value(InstanceSpecsModel::InstanceType {
        standard: "m6i.large".into(),
    })
    .unwrap();
    assert_eq!(
        instance,
        json!({"instance_type": {"standard": "m6i.large"}})
    );

    let schema = serde_json::to_string(&schemars::schema_for!(ComputeModel)).unwrap();
    for key in [
        "big_instance_type",
        "req_big_instance_multiplier",
        "req_big_instance_storage",
    ] {
        assert!(!schema.contains(key), "ComputeModel still has {key}");
    }
}

#[test]
fn request_schemas_have_no_big_fields() {
    for schema in [
        serde_json::to_string(&schemars::schema_for!(StartComputeClusterArgs)).unwrap(),
        serde_json::to_string(&schemars::schema_for!(PatchManifestArgs)).unwrap(),
    ] {
        assert!(!schema.contains("big"), "schema mentions big: {schema}");
        assert!(!schema.contains("multiplier"));
    }
}
