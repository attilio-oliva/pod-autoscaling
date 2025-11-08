use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use futures::StreamExt;

use k8s_openapi::{
    api::core::v1::{Pod, PodSpec, PodStatus},
    serde_json::json,
};
use kube::{
    Api, Client, ResourceExt,
    runtime::{
        controller::{Action, Controller},
        watcher,
    },
};

const MIN_CPU_REQUEST: i32 = 100; // in millicores

#[tokio::main]
async fn main() -> Result<(), kube::Error> {
    let client = Client::try_default()
        .await
        .expect("Failed to create client");

    let pods = Api::<Pod>::namespaced(client.clone(), "default");

    let context = Arc::new(Data {
        client,
        state: Arc::new(RwLock::new(State {
            desired: HashMap::new(),
            current: HashMap::new(),
        })),
    });

    Controller::new(pods, watcher::Config::default())
        .run(reconcile, error_policy, context)
        .for_each(|res| async move {
            match res {
                Ok(o) => println!("Reconciled {:?}", (o.0.name, o.1)),
                Err(e) => println!("Reconcile failed: {:?}", e),
            }
        })
        .await;

    Ok(())
}

async fn reconcile(object: Arc<Pod>, data: Arc<Data>) -> Result<Action, Error> {
    // if resizePolicy annotation is present for cpu resource, perform scaling logic
    if let Some(cpu_resize_policy) = object.spec.as_ref().and_then(|spec| {
        spec.containers.iter().find_map(|container| {
            container
                .resize_policy
                .as_ref()
                .and_then(|policy| policy.iter().find(|p| p.resource_name == "cpu"))
        })
    }) {
        // decrease cpu requests by 100m as an example, like the following:
        // kubectl patch pod resize-demo --subresource resize --patch \
        //'{"spec":{"containers":[{"name":"pause", "resources":{"requests":{"cpu":"800m"}, "limits":{"cpu":"800m"}}}]}}'

        // Here we would actually perform the patch operation
        let current_cpu_request = object
            .spec
            .as_ref()
            .and_then(|spec| {
                spec.containers.iter().find_map(|container| {
                    container.resources.as_ref().and_then(|resources| {
                        resources
                            .requests
                            .as_ref()
                            .and_then(|requests| requests.get("cpu").cloned())
                    })
                })
            })
            .unwrap_or_default()
            .0
            .trim_end_matches('m')
            .parse::<i32>()
            .unwrap_or(0);

        println!(
            "Current CPU request for Pod {}: {}m",
            object.name_any(),
            current_cpu_request
        );

        if current_cpu_request <= MIN_CPU_REQUEST {
            println!(
                "Pod {} CPU request is already at minimum, cannot decrease further",
                object.name_any()
            );
            return Ok(Action::requeue(Duration::from_secs(5)));
        }

        // If the pod currently has QoS "Guaranteed", requests == limits
        // for all containers; changing only requests would change the
        // QoS class, which the API forbids during a resize. In that
        // case include limits in the resize patch to keep QoS constant.
        let qos_class = object
            .status
            .as_ref()
            .and_then(|s| s.qos_class.as_deref())
            .unwrap_or("");

        let new_cpu = format!("{}m", current_cpu_request - 100);

        let patch = if qos_class == "Guaranteed" {
            json!({
                "spec": {
                    "containers": [
                        {
                            "name": object.spec.as_ref().unwrap().containers[0].name,
                            "resources": {
                                "requests": { "cpu": new_cpu },
                                "limits": { "cpu": new_cpu }
                            }
                        }
                    ]
                }
            })
        } else {
            json!({
                "spec": {
                    "containers": [
                        {
                            "name": object.spec.as_ref().unwrap().containers[0].name,
                            "resources": {
                                "requests": { "cpu": new_cpu }
                            }
                        }
                    ]
                }
            })
        };

        let pods: Api<Pod> = Api::namespaced(data.client.clone(), &object.namespace().unwrap());

        pods.patch_subresource(
            "resize",
            &object.name_any(),
            &kube::api::PatchParams::default(),
            &kube::api::Patch::Strategic(&patch),
        )
        .await?;

        println!(
            "Patched Pod {}, CPU request from {} to {}",
            object.name_any(),
            current_cpu_request,
            new_cpu
        );
    } else {
        println!("Pod {} has no resize policy for CPU", object.name_any());
    }
    println!("reconcile request: {}", object.name_any());
    Ok(Action::requeue(Duration::from_secs(5)))
}

fn error_policy(object: Arc<Pod>, error: &Error, data: Arc<Data>) -> Action {
    println!(
        "Reconcile failed for {:?}: {:?}",
        object.metadata.name, error
    );
    Action::requeue(Duration::from_secs(5))
}

#[derive(thiserror::Error, Debug)]
enum Error {
    #[error("Kube API error: {0}")]
    KubeError(#[from] kube::Error),
    #[error("Other error: {0}")]
    Other(String),
}

#[derive(Clone)]
struct Data {
    /// kubernetes client
    client: Client,
    /// In memory state
    state: Arc<RwLock<State>>,
}

#[derive(Clone)]
struct State {
    /// In-memory representation of the desired state
    desired: HashMap<String, PodSpec>,
    /// In-memory representation of the current state
    current: HashMap<String, PodStatus>,
}
