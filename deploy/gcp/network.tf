resource "google_compute_network" "research" {
  name                    = "${var.name_prefix}-research"
  auto_create_subnetworks = false
}

resource "google_compute_network" "live" {
  name                    = "${var.name_prefix}-live"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "research" {
  name                     = "${var.name_prefix}-research"
  region                   = var.region
  network                  = google_compute_network.research.id
  ip_cidr_range            = var.research_cidr
  private_ip_google_access = true
}

resource "google_compute_subnetwork" "live" {
  name                     = "${var.name_prefix}-live"
  region                   = var.region
  network                  = google_compute_network.live.id
  ip_cidr_range            = var.live_cidr
  private_ip_google_access = true
}

resource "google_compute_firewall" "research_iap" {
  name                    = "${var.name_prefix}-research-iap"
  network                 = google_compute_network.research.id
  direction               = "INGRESS"
  source_ranges           = ["35.235.240.0/20"]
  target_service_accounts = [google_service_account.research.email]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

resource "google_compute_address" "live" {
  count        = var.live_address_name == "" ? 1 : 0
  name         = "${var.name_prefix}-live"
  region       = var.region
  address_type = "EXTERNAL"
}

data "google_compute_address" "live" {
  count  = var.live_address_name == "" ? 0 : 1
  name   = var.live_address_name
  region = var.region
}

locals {
  live_address = one(concat(google_compute_address.live[*], data.google_compute_address.live[*]))
}

resource "google_compute_router" "live" {
  name    = "${var.name_prefix}-live"
  region  = var.region
  network = google_compute_network.live.id
}

resource "google_compute_router_nat" "live" {
  name                               = "${var.name_prefix}-live"
  region                             = var.region
  router                             = google_compute_router.live.name
  nat_ip_allocate_option             = "MANUAL_ONLY"
  nat_ips                            = [local.live_address.self_link]
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.live.id
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }
}
