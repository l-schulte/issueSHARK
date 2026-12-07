#!/usr/bin/env bash
set -euo pipefail
PLUGIN_PATH=${1}

ARGS=(--db-database "${4}" --db-hostname "${5}" --db-port "${6}" --project-name "${8}" --issueurl "${9}" --backend "${10}")

if [ -n "${11:-}" ] && [ "${11}" != "None" ]; then
	ARGS+=(--token "${11}")
fi

if [ -n "${2:-}" ] && [ "${2}" != "None" ]; then
	ARGS+=(--db-user "${2}")
fi

if [ -n "${3:-}" ] && [ "${3}" != "None" ]; then
	ARGS+=(--db-password "${3}")
fi

if [ -n "${7:-}" ] && [ "${7}" != "None" ]; then
	ARGS+=(--db-authentication "${7}")
fi

if [ -n "${12:-}" ] && [ "${12}" != "None" ]; then
    ARGS+=(--proxy-host "${12}")
fi

if [ -n "${13:-}" ] && [ "${13}" != "None" ]; then
	ARGS+=(--proxy-port "${13}")
fi

if [ -n "${14:-}" ] && [ "${14}" != "None" ]; then
    ARGS+=(--proxy-user "${14}")
fi

if [ -n "${15:-}" ] && [ "${15}" != "None" ]; then
	ARGS+=(--proxy-password "${15}")
fi

if [ -n "${16:-}" ] && [ "${16}" != "None" ]; then
    ARGS+=(--debug "${16}")
fi

if [ -n "${17:-}" ] && [ "${17}" != "None" ]; then
    ARGS+=(--issue-user "${17}")
fi

if [ -n "${18:-}" ] && [ "${18}" != "None" ]; then
    ARGS+=(--issue-password "${18}")
fi

if [ -n "${19:-}" ] && [ "${19}" != "None" ] && [ "${19}" != "False" ]; then
    ARGS+=(--ssl)
fi

apptainer exec --no-home --bind "/shared/$USER:/shared/$USER" "${1}/issueshark.sif" python3 /issueSHARK/main.py "${ARGS[@]}"
