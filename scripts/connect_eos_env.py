"""Remove ambient cloud and proxy configuration from Connect workers."""

def worker_environment(environ):
    proxies = {'http_proxy', 'https_proxy', 'all_proxy', 'no_proxy', 'ftp_proxy'}
    return {key: value for key, value in environ.items()
            if not key.upper().startswith('AWS_') and key.lower() not in proxies}
