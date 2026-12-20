#!/usr/bin/env bash
# ============================================================================
#  Автотест TCP-чата: поднимает сервер, запускает клиентов, гоняет сценарии,
#  проверяет результат, всё гасит. Никакого интерактива — годится для отчёта
#  и CI.
#
#  Использование:  ./run_tests.sh [port]
#  Код возврата:   0 — все тесты прошли, !=0 — была хотя бы одна ошибка.
# ============================================================================
set -u

PORT="${1:-18888}"
SERVER="./server"
CLIENT="./client"
LOG_DIR="./test_logs"
TMP_DIR="./test_tmp"

PASS=0
FAIL=0

# --- Утилиты ----------------------------------------------------------------
red()   { printf '\033[31m%s\033[0m\n' "$*"; }
green() { printf '\033[32m%s\033[0m\n' "$*"; }
blue()  { printf '\033[34m%s\033[0m\n' "$*"; }

pass() { PASS=$((PASS+1)); green "  ✓ $*"; }
fail() { FAIL=$((FAIL+1)); red   "  ✗ $*"; }

# Проверка, что в файле есть подстрока.  check_grep <file> <pattern> <описание>
check_grep() {
    if grep -qF -- "$2" "$1" 2>/dev/null; then
        pass "$3"
    else
        fail "$3  (не найдено: '$2' в $1)"
        echo "    --- содержимое $1 ---"
        sed 's/^/    /' "$1" 2>/dev/null | head -40
        echo "    ---"
    fi
}

# Проверка, что файла НЕТ в выводе.  check_not_grep <file> <pattern> <описание>
check_not_grep() {
    if grep -qF -- "$2" "$1" 2>/dev/null; then
        fail "$3  (неожиданно найдено: '$2' в $1)"
    else
        pass "$3"
    fi
}

# Ожидание, пока файл не появится или не истечёт таймаут (сек).
wait_for_file() {
    local f="$1" t="${2:-5}"
    local i=0
    while [ ! -e "$f" ] && [ $i -lt $((t*10)) ]; do
        sleep 0.1
        i=$((i+1))
    done
    [ -e "$f" ]
}

# Ожидание подстроки в файле.  wait_for_grep <file> <pattern> [timeout_s]
wait_for_grep() {
    local f="$1" pat="$2" t="${3:-5}"
    local i=0
    while ! grep -qF -- "$pat" "$f" 2>/dev/null && [ $i -lt $((t*10)) ]; do
        sleep 0.1
        i=$((i+1))
    done
    grep -qF -- "$pat" "$f" 2>/dev/null
}

# --- Подготовка -------------------------------------------------------------
cleanup() {
    # Гасим всех потомков, кого бы мы ни запустили.
    jobs -p | xargs -r kill 2>/dev/null || true
    sleep 0.2
    jobs -p | xargs -r kill -9 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

if [ ! -x "$SERVER" ] || [ ! -x "$CLIENT" ]; then
    red "Сначала собери: make"
    exit 1
fi

rm -rf "$LOG_DIR" "$TMP_DIR"
mkdir -p "$LOG_DIR" "$TMP_DIR"
cd "$TMP_DIR" || { red "не могу зайти в $TMP_DIR"; exit 1; }

# Возвращаемся в исходный каталог, чтобы пути к бинарникам остались валидны.
ORIG_PWD="$(cd - >/dev/null && pwd)"
SERVER="$ORIG_PWD/$SERVER"
CLIENT="$ORIG_PWD/$CLIENT"
LOG_DIR="$ORIG_PWD/$LOG_DIR"

# Всё, что делаем дальше, — в TMP_DIR (туда клиенты положат received_*).
# Логи пишем в LOG_DIR (абсолютный путь).
SLOG="$LOG_DIR/server.log"

blue "== Запуск сервера на :$PORT =="
"$SERVER" "$PORT" >"$SLOG" 2>&1 &
SRV_PID=$!
sleep 0.3

if ! kill -0 "$SRV_PID" 2>/dev/null; then
    red "сервер не стартовал"; cat "$SLOG"; exit 1
fi
pass "сервер запущен (pid=$SRV_PID)"

# ============================================================================
#  TEST 1: JOIN — второй клиент виден первому
# ============================================================================
blue "== TEST 1: JOIN =="

"$CLIENT" 127.0.0.1 "$PORT" Alice >"$LOG_DIR/alice.log" 2>&1 < <(sleep 30) &
A_PID=$!
sleep 0.3

"$CLIENT" 127.0.0.1 "$PORT" Bob   >"$LOG_DIR/bob.log"   2>&1 < <(sleep 30) &
B_PID=$!
sleep 0.5

if wait_for_grep "$LOG_DIR/alice.log" "*** Bob has joined ***" 3; then
    pass "Alice видит JOIN Bob"
else
    fail "Alice не увидела JOIN Bob"
fi

if wait_for_grep "$LOG_DIR/bob.log" "Connected to 127.0.0.1:$PORT as Bob" 3; then
    pass "Bob подключился"
else
    fail "Bob не подключился"
fi

# ============================================================================
#  TEST 2: обмен текстом
# ============================================================================
blue "== TEST 2: текст =="

# Отправляем сообщение от Alice. stdin у неё — FIFO, пишем в него.
# Проще: перезапустить Alice с готовым вводом не выйдет (нужен живой процесс).
# Поэтому используем /proc/<pid>/fd/0? Нельзя. Делаем иначе:
# шлём сообщения через отдельные "одноразовые" клиенты, которые подключены
# к тому же серверу. Но тогда нарушится JOIN/LEAVE-логика...
#
# Решение: изначально Alice и Bob запущены с stdin-пайпом, который мы
# держим открытым через exec-fd. Сейчас мы НЕ можем в него писать, потому
# что не сохранили. Переделаем схему: используем named pipes (FIFO).
#
# Чтобы не усложнять: прибиваем Alice/Bob и перезапускаем с FIFO.

kill "$A_PID" "$B_PID" 2>/dev/null || true
sleep 0.2

mkfifo alice.fifo bob.fifo

# Открываем FIFO на чтение в фоне «пустым» писателем, чтобы клиент не получил EOF.
exec 3<>alice.fifo
exec 4<>bob.fifo

"$CLIENT" 127.0.0.1 "$PORT" Alice <alice.fifo >"$LOG_DIR/alice.log" 2>&1 &
A_PID=$!
sleep 0.3

"$CLIENT" 127.0.0.1 "$PORT" Bob   <bob.fifo   >"$LOG_DIR/bob.log"   2>&1 &
B_PID=$!
sleep 0.5

# Alice → Bob
echo "привет от алисы" >&3
sleep 0.3
if wait_for_grep "$LOG_DIR/bob.log" "Alice: привет от алисы" 3; then
    pass "Bob получил текст от Alice"
else
    fail "Bob не получил текст от Alice"
fi

# Bob → Alice
echo "и тебе привет" >&4
sleep 0.3
if wait_for_grep "$LOG_DIR/alice.log" "Bob: и тебе привет" 3; then
    pass "Alice получила текст от Bob"
else
    fail "Alice не получила текст от Bob"
fi

# ============================================================================
#  TEST 3: отправка файла
# ============================================================================
blue "== TEST 3: файл =="

printf 'Hello, this is a test file.\nLine2.\n' > send_me.txt
EXPECTED_HASH="$(sha256sum send_me.txt | awk '{print $1}')"

echo "/send send_me.txt" >&3
sleep 0.5

if wait_for_file "received_send_me.txt" 3; then
    pass "Bob получил файл received_send_me.txt"
else
    fail "файл не появился у Bob"
fi

if [ -f received_send_me.txt ]; then
    GOT_HASH="$(sha256sum received_send_me.txt | awk '{print $1}')"
    if [ "$EXPECTED_HASH" = "$GOT_HASH" ]; then
        pass "содержимое файла совпадает (sha256)"
    else
        fail "содержимое файла НЕ совпадает: $EXPECTED_HASH != $GOT_HASH"
    fi
fi

# ============================================================================
#  TEST 4: /quit → LEAVE
# ============================================================================
blue "== TEST 4: LEAVE =="

echo "/quit" >&4
sleep 0.5

if wait_for_grep "$LOG_DIR/alice.log" "*** Bob has left ***" 3; then
    pass "Alice видит LEAVE Bob"
else
    fail "Alice не увидела LEAVE Bob"
fi

# Закрываем FIFO
exec 3>&-
exec 4>&-
kill "$A_PID" 2>/dev/null || true
wait 2>/dev/null || true

# ============================================================================
#  TEST 5: kill -9 → сервер должен разослать LEAVE
# ============================================================================
blue "== TEST 5: kill -9 =="

exec 3<>alice.fifo
exec 5<>charlie.fifo 2>/dev/null || mkfifo charlie.fifo && exec 5<>charlie.fifo

"$CLIENT" 127.0.0.1 "$PORT" Alice   <alice.fifo   >"$LOG_DIR/alice.log"   2>&1 &
A_PID=$!
sleep 0.3

"$CLIENT" 127.0.0.1 "$PORT" Charlie <charlie.fifo >"$LOG_DIR/charlie.log" 2>&1 &
C_PID=$!
sleep 0.5

# Убиваем Charlie жёстко
kill -9 "$C_PID" 2>/dev/null || true
sleep 0.5

if wait_for_grep "$LOG_DIR/alice.log" "*** Charlie has left ***" 3; then
    pass "сервер разослал LEAVE после kill -9"
else
    fail "сервер не разослал LEAVE после kill -9"
fi

exec 3>&-
exec 5>&-
kill "$A_PID" 2>/dev/null || true
wait 2>/dev/null || true

# ============================================================================
#  TEST 6: сервер жив после всех безобразий
# ============================================================================
blue "== TEST 6: сервер жив =="

if kill -0 "$SRV_PID" 2>/dev/null; then
    pass "сервер не упал"
else
    fail "сервер упал"
fi

# ============================================================================
#  Итог
# ============================================================================
echo
blue "===================== РЕЗУЛЬТАТ ====================="
echo "  PASS: $PASS"
echo "  FAIL: $FAIL"
echo "  логи: $LOG_DIR/"
echo "  рабочая папка: $TMP_DIR/"
echo

if [ "$FAIL" -eq 0 ]; then
    green "ALL TESTS PASSED"
    exit 0
else
    red "$FAIL TEST(S) FAILED"
    exit 1
fi