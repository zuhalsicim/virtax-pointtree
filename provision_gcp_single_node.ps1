# Turnkey 1-Command Single-Server Virtax Cluster Provisioner on Google Cloud (Nested KVM, Kernel 6.17+)
# Cost: ~$0.19/hr (under $0.50 total to deploy Virtax, run `pointtree_cli.py --mode live`, record your 3-min screen video, and delete the VM!)
param(
    [string]$ProjectId = "",
    [string]$Zone = "europe-west3-a",   # Frankfurt (low latency from Marburg, Germany!)
    [string]$VmName = "virtax-hack-node"
)

$ErrorActionPreference = "Stop"

Write-Host "=== Step 1: Downloading official Windows binaries for virtax-install & vx ==="
if (-not (Test-Path ".\virtax-install.exe")) {
    irm https://storage.googleapis.com/virtax-releases/install-virtax-install.ps1 | iex
}
irm https://storage.googleapis.com/virtax-releases/install-vx.ps1 | iex

if (-not $ProjectId) {
    Write-Host "Tip: Pass -ProjectId YOUR_GCP_PROJECT to auto-create the nested-KVM Fedora 43 VM (kernel 6.17+ out of the box!)."
    Write-Host "Or point cluster.toml at ANY Ubuntu 26.04 / Fedora 43 / Hetzner Linux KVM host with kernel >= 6.17:"
    Write-Host "  .\virtax-install.exe init --example single-node"
    Write-Host "  .\virtax-install.exe up cluster.toml --dry-run"
    Write-Host "  .\virtax-install.exe up cluster.toml"
    exit 0
}

Write-Host "=== Step 2: Creating Nested-KVM Compute Engine VM ($VmName in $Zone, Fedora Cloud 43 w/ kernel 6.17+) ==="
gcloud compute instances create $VmName `
    --project=$ProjectId `
    --zone=$Zone `
    --machine-type=n2-standard-4 `
    --enable-nested-virtualization `
    --image-family=fedora-cloud-43 `
    --image-project=fedora-cloud `
    --boot-disk-size=60GB `
    --boot-disk-type=pd-ssd

Write-Host "=== Step 3: Upgrading to latest Fedora 43 kernel (>=6.17) & verifying /dev/kvm ==="
gcloud compute ssh $VmName --project=$ProjectId --zone=$Zone --command="sudo dnf upgrade -y --refresh && sudo systemctl reboot"
Start-Sleep -Seconds 35
$HostInfo = gcloud compute ssh $VmName --project=$ProjectId --zone=$Zone --command="uname -r; ls -l /dev/kvm; ip route get 1.1.1.1"
Write-Host $HostInfo

Write-Host "=== Step 4: Generating starter single-node cluster.toml ==="
.\virtax-install.exe init --example single-node
Write-Host "Edit the 5 host IP/NIC lines in cluster.toml, then run:"
Write-Host "  .\virtax-install.exe up cluster.toml"
Write-Host "  python pointtree_cli.py --mode live"
Write-Host "When finished recording your 3-minute demo video, tear down cleanly:"
Write-Host "  gcloud compute instances delete $VmName --project=$ProjectId --zone=$Zone"
