pub mod protocol;

pub mod task_cluster {
    pub mod v1 {
        tonic::include_proto!("taskcluster.v1");
    }
}
