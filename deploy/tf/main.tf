locals {
  name        = "thanos-adeng-parquet"
  namespace   = "thanos-adeng"
  project_id  = "r6-cti-prd-rokumesh"
  bucket_name = "adeng-thanos-prd-us-east4-parquet-f62a03"
  region      = "us-east4"
}

resource "google_storage_bucket" "thanos_parquet" {
  name          = local.bucket_name
  location      = local.region
  storage_class = "STANDARD"
  project       = local.project_id

  versioning {
    enabled = false
  }

  uniform_bucket_level_access = true

  lifecycle_rule {
    condition {
      age = 365
    }
    action {
      type = "Delete"
    }
  }

  force_destroy = false
}

module "workload_identity" {
  source = "terraform-google-modules/kubernetes-engine/google//modules/workload-identity"

  name                = local.name
  namespace           = local.namespace
  project_id          = local.project_id
  use_existing_k8s_sa = true
  annotate_k8s_sa     = false
  k8s_sa_name         = local.name
}

resource "google_storage_bucket_iam_member" "thanos_parquet_admin" {
  bucket = google_storage_bucket.thanos_parquet.name
  role   = "roles/storage.admin"
  member = format("serviceAccount:%s", module.workload_identity.gcp_service_account_email)
}

resource "google_project_iam_custom_role" "thanos_read_only" {
  project     = local.project_id
  role_id     = "${replace(local.name, "-", "_")}_read"
  title       = "Thanos Parquet Bucket Read Access"
  permissions = [
    "storage.objects.get",
    "storage.objects.list",
    "storage.buckets.get"
  ]
}

resource "google_storage_bucket_iam_member" "thanos_source_bucket_reader" {
  bucket = "adeng-thanos-prd-us-east4-f62a03"
  role   = google_project_iam_custom_role.thanos_read_only.name
  member = format("serviceAccount:%s", module.workload_identity.gcp_service_account_email)
}
