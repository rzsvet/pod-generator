# Build
```bash
docker build -t pod-generator:<you-tag> .
```
Push you image in docker hub repository and set name your image in values.yaml
# Install 
## Vaules
```yaml
image:
  repository: webadm/pod-generator
  pullPolicy: IfNotPresent
  # Overrides the image tag whose default is the chart appVersion.
  tag: "1.0.1"
```
## Normal
```bash
helm upgrade --install pod-generator ./pod-generator --namespace pod-generator --create-namespace
```
## Dry Rung
```bash
helm upgrade --install pod-generator ./pod-generator --namespace pod-generator --create-namespace --dry-run
```