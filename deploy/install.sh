
#!/usr/bin/env bash
# AAE 이상 탐지 모듈 systemd 서비스 설치
# Usage: sudo bash deploy/install.sh

set -Eeuo pipefail

readonly DEPLOY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SYSTEMD_DIR="/etc/systemd/system"

readonly SERVICES=(
    "aae-metric-receiver.service"
    "aae-webhook-receiver.service"
)

readonly TIMER="aae-replay.timer"
readonly LEGACY_SERVICE="anomaly-webhook-receiver.service"

readonly UNITS=(
    "${SERVICES[@]}"
    "aae-replay.service"
    "$TIMER"
)

log() {
    printf '[INFO] %s\n' "$*"
}

warn() {
    printf '[WARN] %s\n' "$*" >&2
}

error() {
    printf '[ERROR] %s\n' "$*" >&2
}

on_error() {
    error "설치 실패 (line: $1, exit: $2)"
}

trap 'on_error "$LINENO" "$?"' ERR

# 1. 실행 환경 검사
check_environment() {
    log "실행 환경 확인"

    if (( EUID != 0 )); then
        error "root 권한이 필요합니다."
        error "sudo bash deploy/install.sh"
        exit 1
    fi

    if ! command -v systemctl >/dev/null 2>&1; then
        error "systemd 환경이 아닙니다."
        exit 1
    fi

    for unit in "${UNITS[@]}"; do
        if [[ ! -f "$DEPLOY_DIR/$unit" ]]; then
            error "유닛 파일이 없습니다: $unit"
            exit 1
        fi
    done
}

# 2. 레거시 서비스 충돌 확인
check_legacy_service() {
    if systemctl is-active --quiet "$LEGACY_SERVICE"; then
        error "기존 웹훅 서비스가 실행 중입니다: $LEGACY_SERVICE"
        error "포트 18081 충돌 가능성이 있습니다."
        error "먼저 아래 명령어를 실행하세요:"
        error "sudo systemctl disable --now $LEGACY_SERVICE"
        exit 1
    fi

    if systemctl is-enabled --quiet "$LEGACY_SERVICE" 2>/dev/null; then
        warn "레거시 서비스가 활성화되어 있습니다: $LEGACY_SERVICE"
        warn "재부팅 시 포트 충돌 가능성이 있습니다."
        warn "sudo systemctl disable $LEGACY_SERVICE"
    fi
}

# 3. systemd 유닛 설치
install_units() {
    log "systemd 유닛 설치"

    for unit in "${UNITS[@]}"; do
        install -m 0644 \
            "$DEPLOY_DIR/$unit" \
            "$SYSTEMD_DIR/$unit"

        log "설치 완료: $unit"
    done

    systemctl daemon-reload
}

# 4. 서비스 활성화 및 시작
start_services() {
    log "서비스 활성화 및 시작"

    for service in "${SERVICES[@]}"; do
        systemctl enable --now "$service"
        log "실행 완료: $service"
    done

    systemctl enable --now "$TIMER"
    log "타이머 활성화 완료: $TIMER"
}

# 5. 설치 결과 확인
check_status() {
    local failed=0

    log "서비스 상태 확인"

    for unit in "${SERVICES[@]}" "$TIMER"; do
        if systemctl is-active --quiet "$unit"; then
            log "ACTIVE: $unit"
        else
            error "INACTIVE: $unit"
            failed=1
        fi
    done

    return "$failed"
}

# 6. 헬스체크
check_health() {
    log "HTTP 헬스체크"

    if ! command -v curl >/dev/null 2>&1; then
        warn "curl이 없어 HTTP 헬스체크를 생략합니다."
        return 0
    fi

    local port

    for port in 18080 18081; do
        if curl --fail --silent --show-error \
            --max-time 5 \
            "http://127.0.0.1:${port}/readyz" \
            >/dev/null; then
            log "HEALTHY: localhost:$port"
        else
            warn "UNHEALTHY: localhost:$port"
            return 1
        fi
    done
}

main() {
    log "AAE 이상 탐지 모듈 설치 시작"

    check_environment
    check_legacy_service
    install_units
    start_services
    check_status
    check_health

    log "AAE 이상 탐지 모듈 설치 완료"
}

main "$@"
