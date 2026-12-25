// Azure resources for the Databricks medallion pipeline.
// Deploys: ADLS Gen2 (landing/bronze/silver/gold/quarantine containers),
// Azure Databricks workspace (Premium — required for Unity Catalog),
// a Databricks access connector (managed identity for Unity Catalog
// external locations), and Key Vault. No clusters are created here:
// job clusters are defined in ../databricks/job_definition.json and only
// run (and bill) while a job executes.
// Deploy: az deployment group create -g <rg> -f main.bicep -p prefix=<unique>

@description('Short unique prefix for resource names, lowercase letters/numbers.')
param prefix string

@description('Azure region.')
param location string = resourceGroup().location

@description('Name of the Databricks-managed resource group (created by Azure).')
param managedResourceGroupName string = '${prefix}-databricks-managed-rg'

param tags object = {
  project: 'ecommerce-medallion'
  environment: 'dev'
}

// ADLS Gen2 storage account (hierarchical namespace = real folders + ACLs)
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: '${prefix}adls'
  location: location
  tags: tags
  sku: { name: 'Standard_LRS' } // cheapest redundancy; fine for dev/portfolio
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

var containers = ['landing', 'bronze', 'silver', 'gold', 'quarantine']
resource containerResources 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [
  for name in containers: {
    parent: blobService
    name: name
    properties: { publicAccess: 'None' }
  }
]

// Access connector: Unity Catalog uses this managed identity to reach ADLS,
// so no storage keys or SAS tokens are stored anywhere.
resource accessConnector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: '${prefix}-access-connector'
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
}

// Storage Blob Data Contributor for the access connector identity.
resource storageRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, accessConnector.id, 'storage-blob-data-contributor')
  scope: storage
  properties: {
    principalId: accessConnector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId(
      'Microsoft.Authorization/roleDefinitions',
      'ba92f5b4-2d11-453d-a403-e96b0029c9fe' // Storage Blob Data Contributor
    )
  }
}

resource workspace 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: '${prefix}-databricks'
  location: location
  tags: tags
  sku: { name: 'premium' } // Unity Catalog needs Premium tier
  properties: {
    managedResourceGroupId: '${subscription().id}/resourceGroups/${managedResourceGroupName}'
  }
}

resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: '${prefix}-kv'
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
  }
}

output storageAccountName string = storage.name
output databricksWorkspaceName string = workspace.name
output accessConnectorId string = accessConnector.id
output keyVaultName string = keyVault.name
output landingPath string = 'abfss://landing@${storage.name}.dfs.core.windows.net/ecommerce'
