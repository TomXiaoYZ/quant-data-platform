resource "google_storage_bucket" "qdp" {
  for_each                    = toset(["lake", "inbox", "receipts"])
  name                        = "${var.name_prefix}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }

  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      with_state                 = "ARCHIVED"
      days_since_noncurrent_time = 30
    }
  }

  lifecycle_rule {
    action {
      type = "AbortIncompleteMultipartUpload"
    }
    condition {
      age = 7
    }
  }
}

locals {
  storage_grants = {
    research_lake     = { bucket = "lake", account = google_service_account.research.email, role = "roles/storage.objectUser" }
    research_inbox    = { bucket = "inbox", account = google_service_account.research.email, role = "roles/storage.objectCreator" }
    research_receipts = { bucket = "receipts", account = google_service_account.research.email, role = "roles/storage.objectViewer" }
    live_inbox        = { bucket = "inbox", account = google_service_account.live.email, role = "roles/storage.objectViewer" }
    live_receipts     = { bucket = "receipts", account = google_service_account.live.email, role = "roles/storage.objectCreator" }
  }
}

resource "google_storage_bucket_iam_member" "qdp" {
  for_each = local.storage_grants
  bucket   = google_storage_bucket.qdp[each.value.bucket].name
  role     = each.value.role
  member   = "serviceAccount:${each.value.account}"
}

# Add the payload as a separate operator action. Terraform owns metadata only.
resource "google_secret_manager_secret" "live" {
  secret_id = "${var.name_prefix}-live-venue"

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_iam_member" "live" {
  secret_id = google_secret_manager_secret.live.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.live.email}"
}

output "buckets" {
  value = { for key, bucket in google_storage_bucket.qdp : key => bucket.name }
}

output "live_secret_id" {
  value = google_secret_manager_secret.live.id
}
