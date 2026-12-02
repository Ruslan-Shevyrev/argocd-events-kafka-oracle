SELECT HOST_NAME||':'||to_char(PORT)||API_PATH||'/stream/applications' AS PATH,
			API_TOKEN AS TOKEN
	FROM ARGOCD_INFO
	WHERE ARGOCD_ID = :argocd_id
