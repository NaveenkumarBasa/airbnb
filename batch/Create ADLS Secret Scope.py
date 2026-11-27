# Databricks notebook source
# MAGIC %md
# MAGIC # Create ADLS Secret Scope
# MAGIC
# MAGIC Creates the Databricks-backed secret scope `adls`, stores the ADLS Gen2 SAS token under `rawfiles-sas`,
# MAGIC and restricts the scope so only the owner can manage it. Used by the **Copy ADLS File To Volume** notebook.
# MAGIC
# MAGIC Paste the SAS token into the `sas_token` widget, run all cells, then clear the widget.

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("scope", "adls")
dbutils.widgets.text("key", "rawfiles-sas")
dbutils.widgets.text("owner", "naveenkumarbasa@outlook.com")
dbutils.widgets.text("sas_token", "")

scope = dbutils.widgets.get("scope")
key = dbutils.widgets.get("key")
owner = dbutils.widgets.get("owner")
sas_token = dbutils.widgets.get("sas_token").strip().lstrip("?")

# COMMAND ----------

# DBTITLE 1,Create scope (skip if it exists)
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import AclPermission

w = WorkspaceClient()

if scope in [s.name for s in w.secrets.list_scopes()]:
    print(f"Scope '{scope}' already exists")
else:
    w.secrets.create_scope(scope=scope, initial_manage_principal="users")
    print(f"Created scope '{scope}'")

# COMMAND ----------

# DBTITLE 1,Store SAS token
if sas_token:
    w.secrets.put_secret(scope=scope, key=key, string_value=sas_token)
    print(f"Stored secret '{scope}/{key}'")
else:
    print("sas_token widget is empty; secret not updated")

# COMMAND ----------

# DBTITLE 1,Restrict access to owner only
w.secrets.put_acl(scope=scope, principal=owner, permission=AclPermission.MANAGE)
if any(a.principal == "users" for a in w.secrets.list_acls(scope=scope)):
    w.secrets.delete_acl(scope=scope, principal="users")

for a in w.secrets.list_acls(scope=scope):
    print(a.principal, a.permission)
print([s.key for s in w.secrets.list_secrets(scope=scope)])
