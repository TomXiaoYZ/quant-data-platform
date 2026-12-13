resource "google_service_account" "research" {
  account_id = "qdp-research-${substr(sha256(var.name_prefix), 0, 12)}"
}

resource "google_service_account" "live" {
  account_id = "qdp-live-${substr(sha256(var.name_prefix), 0, 12)}"
}

resource "google_compute_instance" "research" {
  name         = "${var.name_prefix}-research"
  zone         = var.zone
  machine_type = "e2-medium"

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.research.id
    # Outbound access for research data and updates. Inbound SSH is IAP-only.
    access_config {}
  }

  metadata = {
    enable-oslogin         = "TRUE"
    block-project-ssh-keys = "TRUE"
  }

  service_account {
    email  = google_service_account.research.email
    scopes = ["cloud-platform"]
  }
}

resource "google_compute_instance" "live" {
  name         = "${var.name_prefix}-live"
  zone         = var.zone
  machine_type = "e2-small"

  boot_disk {
    initialize_params {
      image = var.live_boot_image
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.live.id
  }

  metadata = {
    enable-oslogin         = "TRUE"
    block-project-ssh-keys = "TRUE"
  }

  # Inject the separately built qdp-exec entry point through the operator's boot image.
  service_account {
    email  = google_service_account.live.email
    scopes = ["cloud-platform"]
  }
}

resource "google_iap_tunnel_instance_iam_member" "research" {
  instance = google_compute_instance.research.name
  zone     = var.zone
  role     = "roles/iap.tunnelResourceAccessor"
  member   = var.research_operator

  condition {
    title      = "ssh_only"
    expression = "destination.port == 22"
  }
}

resource "google_compute_instance_iam_member" "research" {
  instance_name = google_compute_instance.research.name
  zone          = var.zone
  role          = "roles/compute.osLogin"
  member        = var.research_operator
}

resource "google_service_account_iam_member" "research_operator" {
  service_account_id = google_service_account.research.name
  role               = "roles/iam.serviceAccountUser"
  member             = var.research_operator
}

output "live_egress_ip" {
  value = local.live_address.address
}
