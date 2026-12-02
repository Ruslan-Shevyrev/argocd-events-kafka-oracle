SELECT AHOSTNAME||':'||to_char(APORT)||APATH||'/stream/applications' AS PATH,
			ATOKEN AS TOKEN
	FROM ARGOCD_INFO 
	WHERE AID = :argoid