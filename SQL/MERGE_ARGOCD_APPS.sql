BEGIN
	INSERT INTO ARGOCD_APPS(ARGOCD_ID,
										APP_ID,
										APP_NAMESPACE,
										APP_PROJECT,
										APP_SERVER,
										APP_PATH,
										APP_REVISION,
										APP_URL,
										APP_HEALTH,
										RECONCILED_AT,
										SYNC_STATUS,
										CREATED_AT)
					VALUES(:argocd_id,
							:app_id,
							:app_namespace,
							:app_project,
							:app_server,
							:app_path,
							:app_revision,
							:app_url,
							:app_health,
							:reconciled_at,
							:sync_status,
							:created_at);
EXCEPTION WHEN dup_val_on_index THEN
	UPDATE ARGOCD_APPS
		SET APP_NAMESPACE = :app_namespace,
			APP_PROJECT = :app_project,
			APP_SERVER = :app_server,
			APP_PATH = :app_path,
			APP_REVISION = :app_revision,
			APP_URL = :app_url,
			APP_HEALTH = NVL(:app_health, APP_HEALTH),
			RECONCILED_AT = NVL(:reconciled_at, RECONCILED_AT),
			SYNC_STATUS = NVL(:sync_status, SYNC_STATUS),
			CREATED_AT = NVL(:created_at, CREATED_AT)
	WHERE ARGOCD_ID = :argocd_id
		AND APP_ID = :app_id;
END;
