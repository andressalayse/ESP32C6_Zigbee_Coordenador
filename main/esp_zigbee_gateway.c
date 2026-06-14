#include <string.h>
#include <stdbool.h>
#include <inttypes.h>
#include <math.h>

#include "esp_log.h"
#include "nvs_flash.h"
#include "esp_partition.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"   /* FILA ZIGBEE */
#include "freertos/semphr.h"  /* MUTEX WiFi/Zigbee */
#include "esp_event.h"
#include "esp_system.h"
#include "esp_timer.h"

#include "esp_zigbee_core.h"
#include "esp_zigbee_gateway.h"
#include "esp_zigbee_endpoint.h"
#include "zcl/esp_zigbee_zcl_command.h"
#include "zcl/esp_zigbee_zcl_level.h"
#include "zcl/esp_zigbee_zcl_color_control.h"

#include "driver/gpio.h"
#include "driver/i2c.h"
#include "nvs.h"
#include "mqtt_client.h"
#include "esp_wifi.h"
#include "esp_netif.h"

#define TAG "ZIGBEE_COORDINATOR"

/* ========== FILA ZIGBEE (prints passo 1) =================================
 * Todos os comandos Zigbee saem desta fila e são executados pela task_zigbee,
 * que é o ÚNICO lugar onde esp_wifi_stop/start + Zigbee são chamados.
 * Isso evita condição de corrida com esp_zb_main_loop_iteration().
 * ========================================================================= */
typedef enum {
    CMD_ONOFF,
    CMD_LEVEL,
    CMD_COLOR_XY,
    CMD_COLOR_TEMP,
    CMD_TOMADA,
    CMD_READ_ONOFF   /* sondagem do watchdog — lê atributo OnOff sem mudar estado */
} zb_cmd_type_t;

typedef struct {
    zb_cmd_type_t type;
    int           mesa;
    uint8_t       level;
    uint16_t      x, y;
    uint16_t      mireds;
    bool          on;
    /* para CMD_TOMADA (endereço individual) */
    uint16_t      short_addr;
    uint8_t       endpoint;
} zb_cmd_t;

static QueueHandle_t zb_queue;

/* ── Mutex: serializa todo acesso a esp_wifi_stop/start entre task_zigbee
 *    e task_controle_automatico.
 *    NÃO usar dentro de esp_zb_app_signal_handler (Zigbee task) — risco de
 *    deadlock pois o Zigbee task precisa rodar para callbacks de bind. ── */
static SemaphoreHandle_t wifi_radio_sem = NULL;

/* ========== CONFIGURAÇÕES REDE / MQTT ========== */
#define WIFI_SSID                   "PROJETO"
#define WIFI_PASS                   "12345678"
#define MQTT_BROKER_URI             "mqtt://192.168.0.101:1884"

/* ========== LÂMPADAS: 2 MESAS × 2 LÂMPADAS ========== */
#define MAX_MESAS           4
#define LAMPADAS_POR_MESA   2

/* ========== TOMADAS INTELIGENTES ========== */
#define MAX_TOMADAS         1

/* ========== CONFIGURAÇÕES DE LUX E MODOS ========== */
#define LEITURA_TARGET_LUX          400
#define LEITURA_MIN_LUX             300
#define LEITURA_MAX_LUX             500
#define TRABALHO_TARGET_LUX         625
#define TRABALHO_MIN_LUX            501
#define TRABALHO_MAX_LUX            750



#define INTERVALO_AJUSTE_LUX_MS     800
#define BRILHO_INICIAL              180
#define BRILHO_MINIMO               0
#define BRILHO_MAXIMO               254

/* ========== TEMPOS / THRESHOLDS ========== */
/* PROXIMITY_THRESHOLD_MIN_CM e PROXIMITY_THRESHOLD_CM removidos:
 * a fusão dos sensores HC-SR04 é feita no main.c (ESP32 sensor),
 * que publica o resultado binário em mesaN/ocupado. */
#define TIMER_PROX_MS               30000
#define TIMER_PIR_MS                30000
#define TIMER_TOMADA_MS             5000   /* Tempo para desligar tomada após perder atividade */
#define MAX_AGE_LUX_MS              3000

/* ========== ZIGBEE CHANNEL ========== */
#define ZIGBEE_CHANNEL              25
#define ZIGBEE_CHANNEL_MASK         (1 << ZIGBEE_CHANNEL)

/* ========== DS3231 RTC ========== */
#define RTC_I2C_PORT            I2C_NUM_0
#define RTC_SDA_PIN             6
#define RTC_SCL_PIN             7
#define RTC_SQW_PIN             8   /* reservado, não usado por enquanto */
#define DS3231_I2C_ADDR         0x68

/* Intervalo de re-verificação do CCT circadiano (ms).
   A cada CCT_CHECK_INTERVAL_MS o loop lê o RTC e, se o valor
   calculado difere ≥ CCT_MIRED_THRESHOLD do último aplicado,
   envia cor_temp para as mesas em modo automático. */
#define CCT_CHECK_INTERVAL_MS   60000   /* 1 minuto                         */
#define CCT_MIRED_THRESHOLD     4       /* diferença mínima para reenvio    */

/* ── Confirmação de cor por lâmpada ────────────────────────────────────────
 * Após enviar CMD_COLOR_TEMP ou CMD_COLOR_XY, task_zigbee aguarda report
 * (ou leitura de CurrentX) de cada lâmpada antes de considerar o comando
 * concluído. Se timeout, reenvia apenas para as não confirmadas.            */
#define COLOR_CONFIRM_TIMEOUT_MS  3000  /* ms de espera por tentativa       */

/* ── Acerto de horário via flag compile-time ───────────────────────────────
 * 1. Descomentar #define RTC_SET_TIME
 * 2. Ajustar os valores abaixo
 * 3. Gravar o firmware → o RTC é ajustado uma única vez no boot
 * 4. Comentar novamente e regravar para não sobrescrever a cada reset       */
/*
#define RTC_SET_TIME
#ifdef RTC_SET_TIME
  #define RTC_SET_SEC   0
  #define RTC_SET_MIN   28
  #define RTC_SET_HOUR  23 
  #define RTC_SET_DOW   2  */  /* 1=Dom 2=Seg 3=Ter 4=Qua 5=Qui 6=Sex 7=Sab */ /*
  #define RTC_SET_DAY   20
  #define RTC_SET_MON   4
  #define RTC_SET_YEAR  26 */  /* 2025 → 25                                   */
//#endif 


/* ========== TIPOS E ENUMS ========== */
typedef enum {
    MODO_LEITURA = 0,
    MODO_TRABALHO = 1,
    MODO_PERSONALIZADO = 2
} modo_operacao_t;

typedef struct {
    uint16_t short_addr;
    uint8_t endpoint;
    bool is_on;
    uint8_t current_level;
    bool status_lido;
    bool color_confirmado;   /* true quando report/leitura de cor chegou      */
    bool online;             /* true enquanto dispositivo responde ao watchdog */
    int64_t last_seen_ts;    /* ms desde boot — atualizado a cada resposta ZCL */
    bool probe_pending;      /* sondagem enviada aguardando resposta           */
    int64_t probe_sent_ts;   /* ms quando a sondagem foi enviada               */
    char name[32];
    esp_zb_ieee_addr_t ieee_addr;
    int tentativas_max_brilho;
} lamp_device_t;

typedef struct {
    uint16_t short_addr;
    uint8_t endpoint;
    bool is_on;
    bool status_lido;
    bool online;             /* true enquanto dispositivo responde ao watchdog */
    int64_t last_seen_ts;    /* ms desde boot — atualizado a cada resposta ZCL */
    bool probe_pending;      /* sondagem enviada aguardando resposta           */
    int64_t probe_sent_ts;   /* ms quando a sondagem foi enviada               */
    char name[32];
    esp_zb_ieee_addr_t ieee_addr;
} tomada_device_t;

/* ── DS3231: representação de horário ──────────────────────────────────── */
typedef struct {
    uint8_t sec, min, hour;   /* 00-59 / 00-59 / 00-23 */
    uint8_t dow;              /* 1-7 (1=Dom) */
    uint8_t day, month, year; /* 01-31 / 01-12 / 00-99 (ex: 25 = 2025) */
} rtc_time_t;

/* ── Tabela de CCT circadiana — faixas de horário ─────────────────────────
 *
 * Cada entrada define um intervalo FECHADO [h_ini:m_ini , h_fim:m_fim] e
 * a temperatura de cor (K) constante dentro desse intervalo.
 *
 * A lógica é uma step-function (valor fixo por faixa), refletindo
 * diretamente a tabela do projeto:
 *
 *   18:00–07:59  →  4500 K   (noite / madrugada / manhã cedo)
 *   08:00–09:59  →  5000 K
 *   10:00–11:59  →  5500 K
 *   12:00–13:59  →  6000 K   (pico estimulante)
 *   14:00–15:59  →  5500 K
 *   16:00–17:59  →  5000 K
 *
 * Como a faixa noturna cruza a meia-noite, ela é dividida em duas linhas
 * contíguas na tabela: 00:00–07:59 e 18:00–23:59.
 * Se forem adicionadas entradas da pág. 2, basta incluí-las abaixo.      */

typedef struct {
    uint8_t  h_ini, m_ini;   /* início da faixa (inclusive) */
    uint8_t  h_fim, m_fim;   /* fim   da faixa (inclusive)  */
    uint16_t kelvin;
} cct_entry_t;

static const cct_entry_t cct_tabela[] = {
    {  0,  0,  7, 59, 4500 },   /* 00:00–07:59  noite / madrugada       */
    {  8,  0,  9, 59, 5000 },   /* 08:00–09:59  início do dia           */
    { 10,  0, 11, 59, 5500 },   /* 10:00–11:59  pico matinal            */
    { 12,  0, 13, 59, 6000 },   /* 12:00–13:59  máximo estimulante      */
    { 14,  0, 15, 59, 5500 },   /* 14:00–15:59  tarde / foco            */
    { 16,  0, 17, 59, 5000 },   /* 16:00–17:59  fim de tarde            */
    { 18,  0, 23, 59, 4500 },   /* 18:00–23:59  início da noite         */
};
#define CCT_TABELA_SIZE  ((int)(sizeof(cct_tabela) / sizeof(cct_tabela[0])))

/* 2D: lampadas_mesas[mesa][lamp_na_mesa] */
static lamp_device_t lampadas_mesas[MAX_MESAS][LAMPADAS_POR_MESA];

/* Tomadas inteligentes */
static tomada_device_t tomadas[MAX_TOMADAS];
static int tomada_count = 0;

/* Contagem de lâmpadas pareadas por mesa (0, 1 ou 2) */
static int mesa_lamp_count[MAX_MESAS] = {0};

/* ========== DADOS DOS SENSORES (POR MESA) ========== */
static float mesa_lux[MAX_MESAS] = {0};
/* Resultado binário de ocupância por mesa, publicado pelo ESP32 sensor
 * (main.c) em mesaN/ocupado após fusão OR dos dois HC-SR04. */
static bool  mesa_ocupada[MAX_MESAS]      = {false, false, false, false};
static bool movimento_presenca = false;

/* Modo de operação por mesa */
static modo_operacao_t mesa_modo[MAX_MESAS] = {MODO_LEITURA, MODO_LEITURA, MODO_LEITURA, MODO_LEITURA};

/* timestamps */
static int64_t last_motion_ts = 0;
static int64_t last_prox_mesa_ts[MAX_MESAS] = {0};
static int64_t last_lux_adjust_ts_mesa[MAX_MESAS] = {0};
static int64_t last_lux_update_mesa_ts[MAX_MESAS] = {0};
static int64_t last_tomada_ativo_ts = 0;    /* Último momento com atividade para tomada */

/* Brilho pendente para publicar no dashboard (-1 = nada pendente) */
static int pending_brilho[MAX_MESAS] = {-1, -1, -1, -1};

/* RGB por mesa */
static uint8_t mesa_R[MAX_MESAS] = {0, 0, 0, 0};
static uint8_t mesa_G[MAX_MESAS] = {0, 0, 0, 0};
static uint8_t mesa_B[MAX_MESAS] = {0, 0, 0, 0};

/* MQTT */
static esp_mqtt_client_handle_t mqtt_client = NULL;
static bool mqtt_connected = false;

/* WIFI */
static bool wifi_connected = false;

/* Zigbee */
static bool zigbee_network_ready = false;
static bool boot_init_done = false;

/* ── DS3231 / CCT circadiana ──────────────────────────────────────────── */
static rtc_time_t rtc_current       = {0};   /* último horário lido do RTC  */
static bool       rtc_ok            = false;  /* false se DS3231 não detectado */
static uint16_t   mesa_cct_aplicada[MAX_MESAS] = {0};  /* 0 = não aplicado  */
static int64_t    last_cct_check_ts = 0;      /* timestamp da última checagem */

/* ── Watchdog de conectividade ─────────────────────────────────────────────
 * Fluxo de dois passos para evitar falsos OFF:
 *   1. Dispositivo silencioso por WATCHDOG_TIMEOUT_MS → envia read_attr probe
 *   2. Se probe também não responder em WATCHDOG_PROBE_TIMEOUT_MS → offline   */
#define WATCHDOG_TIMEOUT_MS       600000   /* 10 min sem ZCL → dispara probe   */
#define WATCHDOG_PROBE_TIMEOUT_MS  60000   /* 60 s para responder ao probe      */
#define WATCHDOG_CHECK_MS          60000   /* verificação a cada 1 min          */
static int64_t last_watchdog_ts = 0;

/* Personalizado */
static uint16_t personalizado_target = 625;
static uint16_t personalizado_min = 500;
static uint16_t personalizado_max = 750;

static int mesa_atual;

/* ========== PROTÓTIPOS ========== */
static void carregar_lamps_de_nvs(void);
static void salvar_lamps_em_nvs(void);
static void esp_zb_device_registry(void);
static void esp_zb_send_onoff(uint16_t short_addr, uint8_t endpoint, bool on);
//static void esp_zb_send_level(uint16_t short_addr, uint8_t endpoint, uint8_t level);
static void esp_zb_send_color_temp(uint16_t short_addr, uint8_t endpoint, uint16_t mireds);
static void esp_zb_send_color_xy(uint16_t short_addr, uint8_t endpoint, uint16_t x, uint16_t y);
static void esp_zb_read_attr(uint16_t short_addr, uint8_t endpoint, uint16_t cluster_id, uint16_t attr_id);
static void task_zigbee(void *pvParameters);           /* FILA ZIGBEE */
static void esperar_e_retentar_cor(zb_cmd_t *cmd);    /* confirmação de cor */
static void task_controle_automatico(void *pvParameters);
static void mqtt_app_start(void);
static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data);
static void wifi_init_sta(void);
static void wifi_event_handler(void* arg, esp_event_base_t event_base, int32_t event_id, void* event_data);
/* DS3231 + CCT circadiana */
static void    rtc_i2c_init(void);
static bool    rtc_read_time(rtc_time_t *t);
static uint16_t calcular_cct_circadiano_mireds(int hora, int minuto);
/* Attribute Reporting (OnOff) */
static void esp_zb_bind_onoff_reporting(uint16_t short_addr, uint8_t endpoint);
static void esp_zb_configure_onoff_reporting(uint16_t short_addr, uint8_t endpoint);

static bool ieee_equal(const esp_zb_ieee_addr_t a, const esp_zb_ieee_addr_t b)
{
    return memcmp(a, b, 8) == 0;
}

void rgb_to_xy(uint8_t red, uint8_t green, uint8_t blue, uint16_t *x, uint16_t *y) {
    float r = red / 255.0;
    float g = green / 255.0;
    float b = blue / 255.0;
    r = (r > 0.04045f) ? powf((r + 0.055f) / 1.055f, 2.4f) : (r / 12.92f);
    g = (g > 0.04045f) ? powf((g + 0.055f) / 1.055f, 2.4f) : (g / 12.92f);
    b = (b > 0.04045f) ? powf((b + 0.055f) / 1.055f, 2.4f) : (b / 12.92f);
    float X = r * 0.664511f + g * 0.154324f + b * 0.162028f;
    float Y = r * 0.283881f + g * 0.668433f + b * 0.047685f;
    float Z = r * 0.000088f + g * 0.072310f + b * 0.986039f;
    float sum = X + Y + Z;
    if (sum == 0) sum = 1;
    *x = (uint16_t)(X / sum * 65535);
    *y = (uint16_t)(Y / sum * 65535);
}

/* ================================================================
 *  DS3231 RTC — driver I2C mínimo
 * ================================================================ */

static uint8_t bcd2dec(uint8_t bcd) { return (bcd >> 4) * 10 + (bcd & 0x0F); }
static uint8_t dec2bcd(uint8_t dec) { return ((dec / 10) << 4) | (dec % 10); }

static void rtc_i2c_init(void)
{
    i2c_config_t conf = {
        .mode             = I2C_MODE_MASTER,
        .sda_io_num       = RTC_SDA_PIN,
        .scl_io_num       = RTC_SCL_PIN,
        .sda_pullup_en    = GPIO_PULLUP_ENABLE,
        .scl_pullup_en    = GPIO_PULLUP_ENABLE,
        .master.clk_speed = 100000,
    };
    ESP_ERROR_CHECK(i2c_param_config(RTC_I2C_PORT, &conf));
    ESP_ERROR_CHECK(i2c_driver_install(RTC_I2C_PORT, I2C_MODE_MASTER, 0, 0, 0));
    ESP_LOGI(TAG, "✅ I2C: SDA=%d SCL=%d", RTC_SDA_PIN, RTC_SCL_PIN);
}

static bool rtc_read_time(rtc_time_t *t)
{
    uint8_t reg = 0x00, buf[7] = {0};

    /* Escreve endereço do registrador */
    i2c_cmd_handle_t cmd = i2c_cmd_link_create();
    i2c_master_start(cmd);
    i2c_master_write_byte(cmd, (DS3231_I2C_ADDR << 1) | I2C_MASTER_WRITE, true);
    i2c_master_write_byte(cmd, reg, true);
    i2c_master_stop(cmd);
    esp_err_t ret = i2c_master_cmd_begin(RTC_I2C_PORT, cmd, pdMS_TO_TICKS(100));
    i2c_cmd_link_delete(cmd);
    if (ret != ESP_OK) {
        ESP_LOGW(TAG, "⚠️ RTC write falhou: %s", esp_err_to_name(ret));
        return false;
    }

    /* Lê 7 registradores (sec, min, hora, dow, dia, mês, ano) */
    cmd = i2c_cmd_link_create();
    i2c_master_start(cmd);
    i2c_master_write_byte(cmd, (DS3231_I2C_ADDR << 1) | I2C_MASTER_READ, true);
    i2c_master_read(cmd, buf, 7, I2C_MASTER_LAST_NACK);
    i2c_master_stop(cmd);
    ret = i2c_master_cmd_begin(RTC_I2C_PORT, cmd, pdMS_TO_TICKS(100));
    i2c_cmd_link_delete(cmd);
    if (ret != ESP_OK) {
        ESP_LOGW(TAG, "⚠️ RTC read falhou: %s", esp_err_to_name(ret));
        return false;
    }

    t->sec   = bcd2dec(buf[0] & 0x7F);
    t->min   = bcd2dec(buf[1]);
    t->hour  = bcd2dec(buf[2] & 0x3F);   /* modo 24 h */
    t->dow   = bcd2dec(buf[3]);
    t->day   = bcd2dec(buf[4]);
    t->month = bcd2dec(buf[5] & 0x1F);
    t->year  = bcd2dec(buf[6]);
    return true;
}

#ifdef RTC_SET_TIME
static void rtc_set_time_now(void)
{
    uint8_t buf[8] = {
        0x00,
        dec2bcd(RTC_SET_SEC),
        dec2bcd(RTC_SET_MIN),
        dec2bcd(RTC_SET_HOUR),
        dec2bcd(RTC_SET_DOW),
        dec2bcd(RTC_SET_DAY),
        dec2bcd(RTC_SET_MON),
        dec2bcd(RTC_SET_YEAR),
    };
    i2c_cmd_handle_t cmd = i2c_cmd_link_create();
    i2c_master_start(cmd);
    i2c_master_write_byte(cmd, (DS3231_I2C_ADDR << 1) | I2C_MASTER_WRITE, true);
    i2c_master_write(cmd, buf, 8, true);
    i2c_master_stop(cmd);
    esp_err_t ret = i2c_master_cmd_begin(RTC_I2C_PORT, cmd, pdMS_TO_TICKS(100));
    i2c_cmd_link_delete(cmd);
    if (ret == ESP_OK) {
        ESP_LOGI(TAG, "✅ RTC ajustado: %02d:%02d:%02d  %02d/%02d/20%02d",
            RTC_SET_HOUR, RTC_SET_MIN, RTC_SET_SEC,
            RTC_SET_DAY,  RTC_SET_MON, RTC_SET_YEAR);
    } else {
        ESP_LOGE(TAG, "❌ Falha ao ajustar RTC: %s", esp_err_to_name(ret));
    }
}
#endif

/* ================================================================
 *  CCT circadiana — lookup por faixa (step function)
 *  Retorna mireds (1 000 000 / Kelvin).
 *  Uso restrito a MODO_LEITURA e MODO_TRABALHO.
 * ================================================================ */
static uint16_t calcular_cct_circadiano_mireds(int hora, int minuto)
{
    int min_total = hora * 60 + minuto;

    for (int i = 0; i < CCT_TABELA_SIZE; i++) {
        int t0 = cct_tabela[i].h_ini * 60 + cct_tabela[i].m_ini;
        int t1 = cct_tabela[i].h_fim * 60 + cct_tabela[i].m_fim;
        if (min_total >= t0 && min_total <= t1)
            return (uint16_t)(1000000.0f / (float)cct_tabela[i].kelvin + 0.5f);
    }

    /* Não deveria chegar aqui com a tabela cobrindo 00–23h; usa 4500 K */
    ESP_LOGW(TAG, "⚠️ CCT: %02d:%02d fora da tabela, usando 4500 K", hora, minuto);
    return (uint16_t)(1000000.0f / 4500.0f + 0.5f);
}
static int calcular_ajuste_brilho_18w(float lux_atual, int lux_min, int lux_max, int target_lux)
{
    if (lux_atual >= lux_min && lux_atual <= lux_max) return 0;
    float erro = (float)target_lux - lux_atual;
    if (fabsf(erro) < 15.0f) return 0;
    const float Kp = 0.10f;
    int ajuste = (int)roundf(erro * Kp);
    if (ajuste > 40)  ajuste = 40;
    if (ajuste < -40) ajuste = -40;
    if (ajuste > 0 && ajuste < 5)  ajuste = 5;
    if (ajuste < 0 && ajuste > -5) ajuste = -5;
    ESP_LOGI(TAG, "✨ Controle: Lux=%.1f, erro=%.1f → ajuste %+d", lux_atual, erro, ajuste);
    return ajuste;
}

/* ========== NVS ========== */
static void salvar_lamps_em_nvs(void)
{
    nvs_handle_t handle;
    if (nvs_open("lamp_db", NVS_READWRITE, &handle) != ESP_OK) return;
    for (int m = 0; m < MAX_MESAS; m++) {
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            char key[32];
            snprintf(key, sizeof(key), "lamp_m%d_l%d", m+1, l+1);
            nvs_set_blob(handle, key, &lampadas_mesas[m][l], sizeof(lamp_device_t));
        }
        char kc[32];
        snprintf(kc, sizeof(kc), "cnt_mesa_%d", m+1);
        nvs_set_i32(handle, kc, mesa_lamp_count[m]);
    }
    for (int i = 0; i < MAX_TOMADAS; i++) {
        char key[32];
        snprintf(key, sizeof(key), "tomada_%d", i+1);
        nvs_set_blob(handle, key, &tomadas[i], sizeof(tomada_device_t));
    }
    nvs_set_i32(handle, "count_tomada", tomada_count);
    /* Salva modo e RGB por mesa */
    for (int m = 0; m < MAX_MESAS; m++) {
        char key[32];
        snprintf(key, sizeof(key), "modo_%d", m+1);
        nvs_set_i32(handle, key, (int32_t)mesa_modo[m]);
        snprintf(key, sizeof(key), "rgb_%d", m+1);
        uint32_t rgb_packed = ((uint32_t)mesa_R[m] << 16) | ((uint32_t)mesa_G[m] << 8) | mesa_B[m];
        nvs_set_u32(handle, key, rgb_packed);
    }
    nvs_commit(handle);
    nvs_close(handle);
}

static void carregar_lamps_de_nvs(void)
{
    nvs_handle_t handle;
    if (nvs_open("lamp_db", NVS_READONLY, &handle) != ESP_OK) {
        ESP_LOGI(TAG, "NVS: sem DB (primeiro boot)");
        return;
    }
    size_t size = sizeof(lamp_device_t);
    for (int m = 0; m < MAX_MESAS; m++) {
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            char key[32];
            snprintf(key, sizeof(key), "lamp_m%d_l%d", m+1, l+1);
            if (nvs_get_blob(handle, key, &lampadas_mesas[m][l], &size) == ESP_OK) {
                if (lampadas_mesas[m][l].short_addr != 0) {
                    lampadas_mesas[m][l].status_lido = false;
                    lampadas_mesas[m][l].current_level = BRILHO_INICIAL;
                    lampadas_mesas[m][l].tentativas_max_brilho = 0;
                }
            } else {
                memset(&lampadas_mesas[m][l], 0, sizeof(lamp_device_t));
            }
        }
        char kc[32]; int32_t cnt = 0;
        snprintf(kc, sizeof(kc), "cnt_mesa_%d", m+1);
        if (nvs_get_i32(handle, kc, &cnt) == ESP_OK) {
            mesa_lamp_count[m] = cnt;
        } else {
            mesa_lamp_count[m] = 0;
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0) mesa_lamp_count[m]++;
        }
    }
    /* Carrega tomadas */
    for (int i = 0; i < MAX_TOMADAS; i++) {
        char key[32];
        size_t tsize = sizeof(tomada_device_t);
        snprintf(key, sizeof(key), "tomada_%d", i+1);
        if (nvs_get_blob(handle, key, &tomadas[i], &tsize) == ESP_OK) {
            if (tomadas[i].short_addr != 0) {
                tomadas[i].status_lido = false;
            }
        } else {
            memset(&tomadas[i], 0, sizeof(tomada_device_t));
        }
    }
    int32_t tmp_t = 0;
    if (nvs_get_i32(handle, "count_tomada", &tmp_t) == ESP_OK) {
        tomada_count = tmp_t;
    } else {
        tomada_count = 0;
        for (int i = 0; i < MAX_TOMADAS; i++)
            if (tomadas[i].short_addr != 0) tomada_count++;
    }
    /* Carrega modo e RGB por mesa */
    for (int m = 0; m < MAX_MESAS; m++) {
        char key[32]; int32_t val;
        snprintf(key, sizeof(key), "modo_%d", m+1);
        if (nvs_get_i32(handle, key, &val) == ESP_OK) {
            if (val >= MODO_LEITURA && val <= MODO_PERSONALIZADO)
                mesa_modo[m] = (modo_operacao_t)val;
        }
        uint32_t rgb_packed = 0;
        snprintf(key, sizeof(key), "rgb_%d", m+1);
        if (nvs_get_u32(handle, key, &rgb_packed) == ESP_OK) {
            mesa_R[m] = (rgb_packed >> 16) & 0xFF;
            mesa_G[m] = (rgb_packed >> 8) & 0xFF;
            mesa_B[m] = rgb_packed & 0xFF;
        }
        /* Modos não-personalizados nunca devem ter RGB residual em memória.
         * Zera aqui para que o log e todo o código posterior já vejam (0,0,0).
         * A NVS será sobrescrita na primeira chamada a salvar_lamps_em_nvs(). */
        if (mesa_modo[m] != MODO_PERSONALIZADO) {
            mesa_R[m] = mesa_G[m] = mesa_B[m] = 0;
        }
        const char* ms = mesa_modo[m]==MODO_LEITURA?"Leitura":mesa_modo[m]==MODO_TRABALHO?"Trabalho":"Personalizado";
        ESP_LOGI(TAG, "  Mesa %d: Modo=%s, RGB=(%d,%d,%d)", m+1, ms, mesa_R[m], mesa_G[m], mesa_B[m]);
    }
    nvs_close(handle);

    int total = 0;
    for (int m = 0; m < MAX_MESAS; m++) total += mesa_lamp_count[m];
    if (total > 0) {
        ESP_LOGI(TAG, "✓ %d lâmpada(s) de mesa carregada(s)", total);
        for (int m = 0; m < MAX_MESAS; m++)
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0)
                    ESP_LOGI(TAG, "  - %s: 0x%04x", lampadas_mesas[m][l].name, lampadas_mesas[m][l].short_addr);
    }
    if (tomada_count > 0) {
        ESP_LOGI(TAG, "✓ %d tomada(s) carregada(s)", tomada_count);
        for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++)
            ESP_LOGI(TAG, "  - %s: 0x%04x", tomadas[i].name, tomadas[i].short_addr);
    }

    /* ── Verifica duplicatas de short_addr na NVS ───────────────────────────
     * Se dois slots tiverem o mesmo short_addr, as lâmpadas receberiam
     * comandos cruzados. Loga erro apenas se encontrar duplicata.           */
    for (int m = 0; m < MAX_MESAS; m++)
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            if (lampadas_mesas[m][l].short_addr == 0) continue;
            for (int m2 = 0; m2 < MAX_MESAS; m2++)
                for (int l2 = 0; l2 < LAMPADAS_POR_MESA; l2++) {
                    if (m2 == m && l2 == l) continue;
                    if (lampadas_mesas[m2][l2].short_addr == lampadas_mesas[m][l].short_addr)
                        ESP_LOGE(TAG, "⚠️ NVS: DUPLICATA [M%d L%d] e [M%d L%d] addr=0x%04x",
                            m+1, l+1, m2+1, l2+1, lampadas_mesas[m][l].short_addr);
                }
        }
}

/* ========== ZIGBEE: COMANDOS INDIVIDUAIS ========== */

/* Envia ON/OFF para UMA lâmpada (sem WiFi — task_zigbee gerencia o rádio) */
static void esp_zb_send_onoff(uint16_t short_addr, uint8_t endpoint, bool on)
{
    if (short_addr == 0 || short_addr == 0xFFFF) return;
    
    esp_zb_zcl_on_off_cmd_t cmd_req;
    cmd_req.zcl_basic_cmd.dst_addr_u.addr_short = short_addr;
    cmd_req.zcl_basic_cmd.dst_endpoint = endpoint;
    cmd_req.zcl_basic_cmd.src_endpoint = 1;
    cmd_req.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
    cmd_req.on_off_cmd_id = on ? ESP_ZB_ZCL_CMD_ON_OFF_ON_ID : ESP_ZB_ZCL_CMD_ON_OFF_OFF_ID;
    
    ESP_LOGI(TAG, "📡 Zigbee: %s → 0x%04x", on ? "ON" : "OFF", short_addr);
    esp_zb_zcl_on_off_cmd_req(&cmd_req);
    
    vTaskDelay(pdMS_TO_TICKS(80));
}

/* Envia Level para UMA lâmpada */
/*
static void esp_zb_send_level(uint16_t short_addr, uint8_t endpoint, uint8_t level)
{
    if (short_addr == 0 || short_addr == 0xFFFF) return;
    esp_wifi_stop();
    vTaskDelay(pdMS_TO_TICKS(40));
    
    esp_zb_zcl_move_to_level_cmd_t cmd;
    cmd.zcl_basic_cmd.dst_addr_u.addr_short = short_addr;
    cmd.zcl_basic_cmd.dst_endpoint = endpoint;
    cmd.zcl_basic_cmd.src_endpoint = 1;
    cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
    cmd.level = level;
    cmd.transition_time = 3;
    
    ESP_LOGI(TAG, "💡 Level → 0x%04x: %d", short_addr, level);
    esp_zb_zcl_level_move_to_level_cmd_req(&cmd);
    
    vTaskDelay(pdMS_TO_TICKS(80));
    esp_wifi_start();
    vTaskDelay(pdMS_TO_TICKS(150));
}
*/

/* Envia Color XY para UMA lâmpada (sem WiFi — task_zigbee gerencia o rádio) */
static void esp_zb_send_color_xy(uint16_t short_addr, uint8_t endpoint, uint16_t x, uint16_t y)
{
    if (short_addr == 0 || short_addr == 0xFFFF) return;
    
    esp_zb_zcl_color_move_to_color_cmd_t cmd;
    cmd.zcl_basic_cmd.dst_addr_u.addr_short = short_addr;
    cmd.zcl_basic_cmd.dst_endpoint = endpoint;
    cmd.zcl_basic_cmd.src_endpoint = 1;
    cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
    cmd.color_x = x;
    cmd.color_y = y;
    cmd.transition_time = 5;
    
    esp_zb_zcl_color_move_to_color_cmd_req(&cmd);
    
    vTaskDelay(pdMS_TO_TICKS(300));
}

/* Envia Color Temp para UMA lâmpada.
 * ATENÇÃO: não gerencia WiFi — chamada apenas do contexto da Zigbee task
 * (esp_zb_app_signal_handler). O stop/start fica por conta de task_zigbee. */
static void esp_zb_send_color_temp(uint16_t short_addr, uint8_t endpoint, uint16_t mireds)
{
    if (short_addr == 0 || short_addr == 0xFFFF) return;

    esp_zb_zcl_color_move_to_color_temperature_cmd_t cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.zcl_basic_cmd.dst_addr_u.addr_short = short_addr;
    cmd.zcl_basic_cmd.dst_endpoint = endpoint;
    cmd.zcl_basic_cmd.src_endpoint = 1;
    cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
    cmd.color_temperature = mireds;
    cmd.transition_time = 5;

    esp_zb_zcl_color_move_to_color_temperature_cmd_req(&cmd);

    vTaskDelay(pdMS_TO_TICKS(80));
}

/* Lê atributo de um dispositivo Zigbee.
 * Não gerencia WiFi — pode ser chamada do contexto Zigbee task
 * (signal handler) ou do boot de task_controle_automatico.
 * Durante o boot, task_zigbee já gerencia WiFi via semáforo. */
static void esp_zb_read_attr(uint16_t short_addr, uint8_t endpoint, uint16_t cluster_id, uint16_t attr_id)
{
    if (short_addr == 0 || short_addr == 0xFFFF) return;

    esp_zb_zcl_read_attr_cmd_t read_req;
    memset(&read_req, 0, sizeof(read_req));
    read_req.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
    read_req.zcl_basic_cmd.dst_addr_u.addr_short = short_addr;
    read_req.zcl_basic_cmd.dst_endpoint = endpoint;
    read_req.zcl_basic_cmd.src_endpoint = 1;
    read_req.clusterID = cluster_id;
    uint16_t attr_list[1] = {attr_id};
    read_req.attr_number = 1;
    read_req.attr_field = attr_list;

    esp_zb_zcl_read_attr_cmd_req(&read_req);

    vTaskDelay(pdMS_TO_TICKS(250));
}

/* ========== ATTRIBUTE REPORTING: BIND + CONFIGURE =========================
 * Configura a lâmpada para reportar o atributo OnOff ao coordenador
 * automaticamente quando o estado mudar (e como heartbeat periódico).
 *
 * NOTA: as lâmpadas EweLink não suportam ZDO binding completo, então o
 * bind pode falhar silenciosamente — mas o configure_reporting sozinho já
 * instrui a lâmpada a enviar reports. Ambos são enviados após o pairing.
 * ========================================================================== */

static void esp_zb_bind_onoff_reporting(uint16_t short_addr, uint8_t endpoint)
{
    esp_zb_zdo_bind_req_param_t bind_req;
    memset(&bind_req, 0, sizeof(bind_req));
    esp_zb_get_long_address(bind_req.src_address);
    bind_req.src_endp    = endpoint;
    bind_req.cluster_id  = ESP_ZB_ZCL_CLUSTER_ID_ON_OFF;
    bind_req.dst_addr_mode = ESP_ZB_ZDO_BIND_DST_ADDR_MODE_64_BIT_EXTENDED;
    esp_zb_get_long_address(bind_req.dst_address_u.addr_long);
    bind_req.dst_endp = 1;
    esp_zb_zdo_device_bind_req(&bind_req, NULL, NULL);
    ESP_LOGI(TAG, "🔗 Bind ON/OFF → 0x%04x (pode falhar em EweLink)", short_addr);
}

static void esp_zb_configure_onoff_reporting(uint16_t short_addr, uint8_t endpoint)
{
    esp_zb_zcl_config_report_cmd_t report_cmd;
    memset(&report_cmd, 0, sizeof(report_cmd));
    report_cmd.zcl_basic_cmd.dst_addr_u.addr_short = short_addr;
    report_cmd.zcl_basic_cmd.dst_endpoint          = endpoint;
    report_cmd.zcl_basic_cmd.src_endpoint          = 1;
    report_cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
    report_cmd.clusterID    = ESP_ZB_ZCL_CLUSTER_ID_ON_OFF;
    /* direction não é membro desta versão do SDK — removido */

    esp_zb_zcl_config_report_record_t record;
    memset(&record, 0, sizeof(record));
    record.attributeID   = ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID;
    record.attrType      = ESP_ZB_ZCL_ATTR_TYPE_BOOL;
    record.min_interval  = 0;    /* Reporta imediatamente quando mudar */
    record.max_interval  = 300;  /* Heartbeat a cada 5 minutos         */

    report_cmd.record_number = 1;
    report_cmd.record_field  = &record;

    esp_zb_zcl_config_report_cmd_req(&report_cmd);
    ESP_LOGI(TAG, "📡 Configure Reporting ON/OFF → 0x%04x (min=0s max=300s)", short_addr);
}

/* ========== COMANDOS PARA MESA (ambas as lâmpadas, 1 WiFi-off window) ========== */

/* ON/OFF para todas as lâmpadas de uma mesa (sem WiFi — task_zigbee gerencia) */
static void mesa_send_onoff(int m, bool on)
{
    for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
        if (lampadas_mesas[m][l].short_addr == 0 || lampadas_mesas[m][l].short_addr == 0xFFFF) continue;
        if (!lampadas_mesas[m][l].online && lampadas_mesas[m][l].last_seen_ts != 0) {
            ESP_LOGW(TAG, "⚠️ %s offline — comando %s ignorado",
                lampadas_mesas[m][l].name, on ? "ON" : "OFF");
            continue;
        }

        esp_zb_zcl_on_off_cmd_t cmd;
        cmd.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[m][l].short_addr;
        cmd.zcl_basic_cmd.dst_endpoint = lampadas_mesas[m][l].endpoint;
        cmd.zcl_basic_cmd.src_endpoint = 1;
        cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
        cmd.on_off_cmd_id = on ? ESP_ZB_ZCL_CMD_ON_OFF_ON_ID : ESP_ZB_ZCL_CMD_ON_OFF_OFF_ID;
        
        ESP_LOGI(TAG, "📡 %s → %s", on ? "ON" : "OFF", lampadas_mesas[m][l].name);
        esp_zb_zcl_on_off_cmd_req(&cmd);
        lampadas_mesas[m][l].is_on = on;
        if (on) lampadas_mesas[m][l].tentativas_max_brilho = 0;
        
        vTaskDelay(pdMS_TO_TICKS(80));
    }
}

/* Level para todas as lâmpadas de uma mesa (sem WiFi — task_zigbee gerencia) */
static void mesa_send_level(int m, uint8_t level)
{
    for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
        if (lampadas_mesas[m][l].short_addr == 0 || lampadas_mesas[m][l].short_addr == 0xFFFF) continue;
        if (!lampadas_mesas[m][l].online && lampadas_mesas[m][l].last_seen_ts != 0) continue;
        
        esp_zb_zcl_move_to_level_cmd_t cmd;
        cmd.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[m][l].short_addr;
        cmd.zcl_basic_cmd.dst_endpoint = lampadas_mesas[m][l].endpoint;
        cmd.zcl_basic_cmd.src_endpoint = 1;
        cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
        cmd.level = level;
        cmd.transition_time = 3;
        
        ESP_LOGI(TAG, "💡 Level %d → %s", level, lampadas_mesas[m][l].name);
        esp_zb_zcl_level_move_to_level_cmd_req(&cmd);
        lampadas_mesas[m][l].current_level = level;
        
        vTaskDelay(pdMS_TO_TICKS(80));
    }
}

/* Color Temp para todas as lâmpadas de uma mesa (sem WiFi — task_zigbee gerencia) */
static void mesa_send_color_temp(int m, uint16_t mireds)
{
    for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
        if (lampadas_mesas[m][l].short_addr == 0 || lampadas_mesas[m][l].short_addr == 0xFFFF) continue;
        if (!lampadas_mesas[m][l].online && lampadas_mesas[m][l].last_seen_ts != 0) continue;
        
        esp_zb_zcl_color_move_to_color_temperature_cmd_t cmd;
        cmd.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[m][l].short_addr;
        cmd.zcl_basic_cmd.dst_endpoint = lampadas_mesas[m][l].endpoint;
        cmd.zcl_basic_cmd.src_endpoint = 1;
        cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
        cmd.color_temperature = mireds;
        cmd.transition_time = 5;
        
        ESP_LOGI(TAG, "🎨 CT %d → %s", mireds, lampadas_mesas[m][l].name);
        esp_zb_zcl_color_move_to_color_temperature_cmd_req(&cmd);
        
        vTaskDelay(pdMS_TO_TICKS(80));
    }
}

/* Color XY para todas as lâmpadas de uma mesa (sem WiFi — task_zigbee gerencia) */
static void mesa_send_color_xy(int m, uint16_t x, uint16_t y)
{
    for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
        if (lampadas_mesas[m][l].short_addr == 0 || lampadas_mesas[m][l].short_addr == 0xFFFF) continue;
        if (!lampadas_mesas[m][l].online && lampadas_mesas[m][l].last_seen_ts != 0) continue;
        
        esp_zb_zcl_color_move_to_color_cmd_t cmd;
        cmd.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[m][l].short_addr;
        cmd.zcl_basic_cmd.dst_endpoint = lampadas_mesas[m][l].endpoint;
        cmd.zcl_basic_cmd.src_endpoint = 1;
        cmd.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
        cmd.color_x = x;
        cmd.color_y = y;
        cmd.transition_time = 5;
        
        ESP_LOGI(TAG, "🎨 XY (%u,%u) → %s", x, y, lampadas_mesas[m][l].name);
        esp_zb_zcl_color_move_to_color_cmd_req(&cmd);
        
        vTaskDelay(pdMS_TO_TICKS(300));
    }
}

static void esp_zb_device_registry(void)
{
    /* Conta totais */
    int total_lamps = 0, total_ok = 0, total_falha = 0;
    for (int m = 0; m < MAX_MESAS; m++)
        for (int l = 0; l < LAMPADAS_POR_MESA; l++)
            if (lampadas_mesas[m][l].short_addr != 0 && lampadas_mesas[m][l].short_addr != 0xFFFF) {
                total_lamps++;
                if (lampadas_mesas[m][l].online)
                    total_ok++;
                else
                    total_falha++;
            }
    int total_tomadas = 0, tomadas_ok = 0, tomadas_falha = 0;
    for (int i = 0; i < MAX_TOMADAS; i++)
        if (tomadas[i].short_addr != 0 && tomadas[i].short_addr != 0xFFFF) {
            total_tomadas++;
            if (tomadas[i].online)
                tomadas_ok++;
            else
                tomadas_falha++;
        }

    ESP_LOGI(TAG, "");
    ESP_LOGI(TAG, "╔══════════════════════════════════════════════════════════════════════╗");
    ESP_LOGI(TAG, "║                     STATUS DOS DISPOSITIVOS                         ║");
    ESP_LOGI(TAG, "╠═══════════════╦══════════╦═══════╦════════╦══════════╦═══════════════╣");
    ESP_LOGI(TAG, "║ Dispositivo   ║ Endereco ║ On/Off║ Brilho ║  Status  ║     Modo      ║");
    ESP_LOGI(TAG, "╠═══════════════╬══════════╬═══════╬════════╬══════════╬═══════════════╣");

    for (int m = 0; m < MAX_MESAS; m++) {
        const char* modo_str = mesa_modo[m]==MODO_LEITURA  ? "Leitura" :
                               mesa_modo[m]==MODO_TRABALHO ? "Trabalho" : "Personalizado";
        bool tem_lamp = false;
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            if (lampadas_mesas[m][l].short_addr == 0 || lampadas_mesas[m][l].short_addr == 0xFFFF) continue;
            tem_lamp = true;
            /* online=true → OK; online=false → FALHA */
            bool confirmado = lampadas_mesas[m][l].online;
            const char *status_str = confirmado ? "  OK  " : "FALHA ";
            bool on_display = confirmado ? lampadas_mesas[m][l].is_on : false;
            ESP_LOGI(TAG, "║ %-13s ║  0x%04x  ║  %-3s  ║  %3d   ║  %s  ║ %-13s ║",
                lampadas_mesas[m][l].name,
                lampadas_mesas[m][l].short_addr,
                on_display ? "ON" : "OFF",
                lampadas_mesas[m][l].current_level,
                status_str, modo_str);
        }
        if (!tem_lamp && mesa_lamp_count[m] == 0) {
            ESP_LOGI(TAG, "║ Mesa%d (vazia) ║    --    ║  --   ║   --   ║   --   ║ %-13s ║", m+1, modo_str);
        }
    }

    if (total_tomadas > 0) {
        ESP_LOGI(TAG, "╠═══════════════╬══════════╬═══════╬════════╬══════════╬═══════════════╣");
        for (int i = 0; i < MAX_TOMADAS; i++) {
            if (tomadas[i].short_addr == 0 || tomadas[i].short_addr == 0xFFFF) continue;
            const char *status_str = tomadas[i].status_lido ? "  OK  " : "FALHA ";
            bool on_display = tomadas[i].status_lido ? tomadas[i].is_on : false;
            ESP_LOGI(TAG, "║ %-13s ║  0x%04x  ║  %-3s  ║   --   ║  %s  ║       --      ║",
                tomadas[i].name,
                tomadas[i].short_addr,
                on_display ? "ON" : "OFF",
                status_str);
        }
    }

    ESP_LOGI(TAG, "╠═══════════════╩══════════╩═══════╩════════╩══════════╩═══════════════╣");
    char resumo[80];
    snprintf(resumo, sizeof(resumo), "  Lampadas: %d total | %d OK | %d falha", total_lamps, total_ok, total_falha);
    ESP_LOGI(TAG, "║ %-68s ║", resumo);
    snprintf(resumo, sizeof(resumo), "  Tomadas:  %d total | %d OK | %d falha", total_tomadas, tomadas_ok, tomadas_falha);
    ESP_LOGI(TAG, "║ %-68s ║", resumo);
    if (total_falha > 0 || tomadas_falha > 0) {
        ESP_LOGW(TAG, "║ %-68s ║", "  ATENCAO: Dispositivos FALHA estao marcados como OFF!");
    } else {
        ESP_LOGI(TAG, "║ %-68s ║", "  Todos os dispositivos verificados! Polling ativo (60s).");
    }
    ESP_LOGI(TAG, "╚══════════════════════════════════════════════════════════════════════╝");
    ESP_LOGI(TAG, "");
}

/* =========================================================================
 * esperar_e_retentar_cor
 * ─────────────────────────────────────────────────────────────────────────
 * Chamada de task_zigbee DEPOIS de liberar o WiFi (semáforo já dado).
 * Aguarda o report de ColorTemp (CMD_COLOR_TEMP) ou a resposta de leitura
 * de CurrentX (CMD_COLOR_XY) de cada lâmpada da mesa.
 * Reenvia indefinidamente para as lâmpadas pendentes até que TODAS
 * confirmem a aplicação da cor. Não há limite de tentativas.
 * ========================================================================= */
static void esperar_e_retentar_cor(zb_cmd_t *cmd)
{
    //int tentativa = 0;

    //while (1) {
	for(int tentativa = 0; tentativa < 20; tentativa++){	
        /* Aguarda confirmação de todas as lâmpadas da mesa */
        int waited = 0;
        while (waited < COLOR_CONFIRM_TIMEOUT_MS) {
            bool all_ok = true;
            for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                if (lampadas_mesas[cmd->mesa][l].short_addr == 0) continue;
                if (!lampadas_mesas[cmd->mesa][l].color_confirmado) { all_ok = false; break; }
            }
            if (all_ok) break;
            vTaskDelay(pdMS_TO_TICKS(100));
            waited += 100;
        }

        /* Verifica quem confirmou */
        bool todas_ok = true;
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            if (lampadas_mesas[cmd->mesa][l].short_addr == 0) continue;
            if (!lampadas_mesas[cmd->mesa][l].color_confirmado)
                todas_ok = false;
        }

        if (todas_ok) {
            ESP_LOGI(TAG, "✅ Cor confirmada em todas as lâmpadas da Mesa %d (tentativa %d)",
                cmd->mesa + 1, tentativa + 1);
            return;
        }

        /* Ainda há pendentes — reenvia apenas para elas */
        tentativa++;
        ESP_LOGW(TAG, "⚠️ Mesa %d: aguardando confirmação de cor (tentativa %d)...",
            cmd->mesa + 1, tentativa);

        xSemaphoreTake(wifi_radio_sem, portMAX_DELAY);
        esp_wifi_stop();
        vTaskDelay(pdMS_TO_TICKS(40));

        bool primeiro = true;
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            if (lampadas_mesas[cmd->mesa][l].short_addr == 0) continue;
            if (lampadas_mesas[cmd->mesa][l].color_confirmado) continue;

            if (!primeiro) {
                esp_wifi_start();
                vTaskDelay(pdMS_TO_TICKS(200));
                esp_wifi_stop();
                vTaskDelay(pdMS_TO_TICKS(40));
            }
            primeiro = false;

            ESP_LOGW(TAG, "🔁 Retry %d — Mesa%d L%d addr=0x%04x",
                tentativa, cmd->mesa + 1, l,
                lampadas_mesas[cmd->mesa][l].short_addr);

            if (cmd->type == CMD_COLOR_TEMP) {
                esp_zb_zcl_color_move_to_color_temperature_cmd_t c;
                memset(&c, 0, sizeof(c));
                c.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[cmd->mesa][l].short_addr;
                c.zcl_basic_cmd.dst_endpoint          = lampadas_mesas[cmd->mesa][l].endpoint;
                c.zcl_basic_cmd.src_endpoint          = 1;
                c.address_mode      = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                c.color_temperature = cmd->mireds;
                c.transition_time   = 5;
                esp_zb_zcl_color_move_to_color_temperature_cmd_req(&c);
                vTaskDelay(pdMS_TO_TICKS(150));
                /* Leitura de ColorTemperature como confirmação para modo CT */
                esp_zb_read_attr(lampadas_mesas[cmd->mesa][l].short_addr,
                    lampadas_mesas[cmd->mesa][l].endpoint,
                    ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL, 0x0007);
            } else { /* CMD_COLOR_XY */
                esp_zb_zcl_color_move_to_color_cmd_t c;
                memset(&c, 0, sizeof(c));
                c.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[cmd->mesa][l].short_addr;
                c.zcl_basic_cmd.dst_endpoint          = lampadas_mesas[cmd->mesa][l].endpoint;
                c.zcl_basic_cmd.src_endpoint          = 1;
                c.address_mode    = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                c.color_x         = cmd->x;
                c.color_y         = cmd->y;
                c.transition_time = 5;
                esp_zb_zcl_color_move_to_color_cmd_req(&c);
                vTaskDelay(pdMS_TO_TICKS(150));
                /* Leitura de CurrentX como confirmação para modo XY */
                esp_zb_read_attr(lampadas_mesas[cmd->mesa][l].short_addr,
                    lampadas_mesas[cmd->mesa][l].endpoint,
                    ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL, 0x0003);
            }
            vTaskDelay(pdMS_TO_TICKS(300));
        }

        esp_wifi_start();
        vTaskDelay(pdMS_TO_TICKS(150));
        xSemaphoreGive(wifi_radio_sem);
    }
}

/* =========================================================================
 * PASSO 2 — task_zigbee (prints 2-5)
 * ─────────────────────────────────────────────────────────────────────────
 * Task dedicada: bloqueia na fila com portMAX_DELAY, para o WiFi, executa
 * o comando Zigbee e reinicia o WiFi. É o ÚNICO contexto onde WiFi stop/
 * start + SDK Zigbee são chamados, eliminando condições de corrida.
 *
 * Flood protection (passo 6): se a fila acumular > 5 itens, é limpa para
 * evitar atraso em cadeia.
 * ========================================================================= */
static void task_zigbee(void *pv)
{
    zb_cmd_t cmd;

    while (1) {
        if (xQueueReceive(zb_queue, &cmd, portMAX_DELAY)) {

            if (uxQueueMessagesWaiting(zb_queue) > 5) {
                xQueueReset(zb_queue);
                ESP_LOGW(TAG, "⚠️ Fila Zigbee > 5 itens — resetada");
            }

            /* Serializa com task_zigbee (semáforo) */
            xSemaphoreTake(wifi_radio_sem, portMAX_DELAY);
            esp_wifi_stop();
            vTaskDelay(pdMS_TO_TICKS(40));

            switch (cmd.type) {

            case CMD_ONOFF:
                ESP_LOGW(TAG, "╔═[CMD_ONOFF] mesa=%d on=%d", cmd.mesa, cmd.on);
                for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                    if (lampadas_mesas[cmd.mesa][l].short_addr == 0) continue;
                    ESP_LOGW(TAG, "║  L%d: addr=0x%04x name=%s",
                        l, lampadas_mesas[cmd.mesa][l].short_addr,
                        lampadas_mesas[cmd.mesa][l].name);
                    if (l > 0) {
                        esp_wifi_start();
                        vTaskDelay(pdMS_TO_TICKS(200));
                        esp_wifi_stop();
                        vTaskDelay(pdMS_TO_TICKS(40));
                    }
                    esp_zb_zcl_on_off_cmd_t c;
                    memset(&c, 0, sizeof(c));
                    c.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[cmd.mesa][l].short_addr;
                    c.zcl_basic_cmd.dst_endpoint = lampadas_mesas[cmd.mesa][l].endpoint;
                    c.zcl_basic_cmd.src_endpoint = 1;
                    c.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                    c.on_off_cmd_id = cmd.on ? ESP_ZB_ZCL_CMD_ON_OFF_ON_ID
                                              : ESP_ZB_ZCL_CMD_ON_OFF_OFF_ID;
                    esp_zb_zcl_on_off_cmd_req(&c);
                    lampadas_mesas[cmd.mesa][l].is_on = cmd.on;
                    if (cmd.on) lampadas_mesas[cmd.mesa][l].tentativas_max_brilho = 0;
                    vTaskDelay(pdMS_TO_TICKS(300));
                }
                ESP_LOGW(TAG, "╚═[CMD_ONOFF] done");
                break;

            case CMD_LEVEL:
                ESP_LOGW(TAG, "╔═[CMD_LEVEL] mesa=%d level=%d", cmd.mesa, cmd.level);
                for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                    if (lampadas_mesas[cmd.mesa][l].short_addr == 0) continue;
                    ESP_LOGW(TAG, "║  L%d: addr=0x%04x name=%s",
                        l, lampadas_mesas[cmd.mesa][l].short_addr,
                        lampadas_mesas[cmd.mesa][l].name);
                    if (l > 0) {
                        esp_wifi_start();
                        vTaskDelay(pdMS_TO_TICKS(200));
                        esp_wifi_stop();
                        vTaskDelay(pdMS_TO_TICKS(40));
                    }
                    esp_zb_zcl_move_to_level_cmd_t c;
                    memset(&c, 0, sizeof(c));
                    c.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[cmd.mesa][l].short_addr;
                    c.zcl_basic_cmd.dst_endpoint = lampadas_mesas[cmd.mesa][l].endpoint;
                    c.zcl_basic_cmd.src_endpoint = 1;
                    c.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                    c.level = cmd.level;
                    c.transition_time = 3;
                    esp_zb_zcl_level_move_to_level_cmd_req(&c);
                    lampadas_mesas[cmd.mesa][l].current_level = cmd.level;
                    vTaskDelay(pdMS_TO_TICKS(300));
                }
                ESP_LOGW(TAG, "╚═[CMD_LEVEL] done");
                break;

            case CMD_COLOR_XY:
                /* Limpa flags de confirmação antes de enviar */
                for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                    lampadas_mesas[cmd.mesa][l].color_confirmado = false;
                ESP_LOGW(TAG, "╔═[CMD_COLOR_XY] mesa=%d x=%u y=%u", cmd.mesa, cmd.x, cmd.y);
                for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                    if (lampadas_mesas[cmd.mesa][l].short_addr == 0) continue;
                    ESP_LOGW(TAG, "║  L%d: addr=0x%04x name=%s",
                        l, lampadas_mesas[cmd.mesa][l].short_addr,
                        lampadas_mesas[cmd.mesa][l].name);
                    if (l > 0) {
                        esp_wifi_start();
                        vTaskDelay(pdMS_TO_TICKS(200));
                        esp_wifi_stop();
                        vTaskDelay(pdMS_TO_TICKS(40));
                    }
                    esp_zb_zcl_color_move_to_color_cmd_t c;
                    memset(&c, 0, sizeof(c));
                    c.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[cmd.mesa][l].short_addr;
                    c.zcl_basic_cmd.dst_endpoint = lampadas_mesas[cmd.mesa][l].endpoint;
                    c.zcl_basic_cmd.src_endpoint = 1;
                    c.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                    c.color_x = cmd.x;
                    c.color_y = cmd.y;
                    c.transition_time = 5;
                    esp_zb_zcl_color_move_to_color_cmd_req(&c);
                    vTaskDelay(pdMS_TO_TICKS(150));
                    /* Solicita leitura de CurrentX: resposta confirma que a lâmpada
                     * processou o comando (EweLink pode não fazer report de XY) */
                    esp_zb_read_attr(lampadas_mesas[cmd.mesa][l].short_addr,
                        lampadas_mesas[cmd.mesa][l].endpoint,
                        ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL, 0x0003);
                    //vTaskDelay(pdMS_TO_TICKS(150));
                    vTaskDelay(pdMS_TO_TICKS(50));
                }
                ESP_LOGW(TAG, "╚═[CMD_COLOR_XY] done");
                break;

            case CMD_COLOR_TEMP:
                /* Limpa flags de confirmação antes de enviar */
                for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                    lampadas_mesas[cmd.mesa][l].color_confirmado = false;
                ESP_LOGW(TAG, "╔═[CMD_COLOR_TEMP] mesa=%d mireds=%d", cmd.mesa, cmd.mireds);
                for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                    if (lampadas_mesas[cmd.mesa][l].short_addr == 0) continue;
                    ESP_LOGW(TAG, "║  L%d: addr=0x%04x name=%s",
                        l, lampadas_mesas[cmd.mesa][l].short_addr,
                        lampadas_mesas[cmd.mesa][l].name);
                    if (l > 0) {
                        esp_wifi_start();
                        vTaskDelay(pdMS_TO_TICKS(200));
                        esp_wifi_stop();
                        vTaskDelay(pdMS_TO_TICKS(40));
                    }
                    esp_zb_zcl_color_move_to_color_temperature_cmd_t c;
                    memset(&c, 0, sizeof(c));
                    c.zcl_basic_cmd.dst_addr_u.addr_short = lampadas_mesas[cmd.mesa][l].short_addr;
                    c.zcl_basic_cmd.dst_endpoint = lampadas_mesas[cmd.mesa][l].endpoint;
                    c.zcl_basic_cmd.src_endpoint = 1;
                    c.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                    c.color_temperature = cmd.mireds;
                    c.transition_time = 5;
                    esp_zb_zcl_color_move_to_color_temperature_cmd_req(&c);
                    vTaskDelay(pdMS_TO_TICKS(150));
                    /* Leitura de ColorTemperature: resposta confirma que a lâmpada
                     * processou o comando (similar ao read de CurrentX no modo XY) */
                    esp_zb_read_attr(lampadas_mesas[cmd.mesa][l].short_addr,
                        lampadas_mesas[cmd.mesa][l].endpoint,
                        ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL, 0x0007);
                    vTaskDelay(pdMS_TO_TICKS(150));
                }
                ESP_LOGW(TAG, "╚═[CMD_COLOR_TEMP] done");
                break;

            case CMD_TOMADA:
                if (cmd.short_addr != 0 && cmd.short_addr != 0xFFFF) {
                    esp_zb_zcl_on_off_cmd_t c;
                    memset(&c, 0, sizeof(c));
                    c.zcl_basic_cmd.dst_addr_u.addr_short = cmd.short_addr;
                    c.zcl_basic_cmd.dst_endpoint = cmd.endpoint;
                    c.zcl_basic_cmd.src_endpoint = 1;
                    c.address_mode = ESP_ZB_APS_ADDR_MODE_16_ENDP_PRESENT;
                    c.on_off_cmd_id = cmd.on ? ESP_ZB_ZCL_CMD_ON_OFF_ON_ID
                                              : ESP_ZB_ZCL_CMD_ON_OFF_OFF_ID;
                    ESP_LOGI(TAG, "🔌 Zigbee tomada: %s → 0x%04x",
                             cmd.on ? "ON" : "OFF", cmd.short_addr);
                    esp_zb_zcl_on_off_cmd_req(&c);
                    vTaskDelay(pdMS_TO_TICKS(300));
                }
                break;

            case CMD_READ_ONOFF:
                /* Probe do watchdog: lê atributo OnOff sem alterar estado.
                 * A resposta chega no zb_action_handler e atualiza last_seen_ts,
                 * cancela probe_pending e corrige is_on se necessário.          */
                if (cmd.short_addr != 0 && cmd.short_addr != 0xFFFF) {
                    ESP_LOGI(TAG, "🔍 Probe OnOff → 0x%04x", cmd.short_addr);
                    esp_zb_read_attr(cmd.short_addr, cmd.endpoint,
                        ESP_ZB_ZCL_CLUSTER_ID_ON_OFF,
                        ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);
                    vTaskDelay(pdMS_TO_TICKS(300));
                }
                break;

            default: break;
            }

            esp_wifi_start();
            vTaskDelay(pdMS_TO_TICKS(150));
            xSemaphoreGive(wifi_radio_sem);

            /* Aguarda confirmação de cor para todos os modos */
            if (cmd.type == CMD_COLOR_TEMP || cmd.type == CMD_COLOR_XY) {
                esperar_e_retentar_cor(&cmd);
            }
        }
    }
}

/* ── Helper inline: enfileira com proteção de flood ─────────────────────── */
static inline void zb_send(zb_cmd_t cmd)
{
    if (uxQueueMessagesWaiting(zb_queue) > 5) {
        xQueueReset(zb_queue);
        ESP_LOGW(TAG, "⚠️ zb_send: fila cheia, reset");
    }
    xQueueSend(zb_queue, &cmd, 0);
}

/* ========== TASK: CONTROLE AUTOMÁTICO ========== */
static void task_controle_automatico(void *pvParameters)
{
    ESP_LOGI(TAG, "✓ Task de controle iniciada (%d mesas × %d lâmpadas)", MAX_MESAS, LAMPADAS_POR_MESA);
    
    /* Garante RGB correto por modo:
     * - MODO_PERSONALIZADO sem cor salva → branco (255,255,255) como fallback
     * - MODO_LEITURA / MODO_TRABALHO    → sempre (0,0,0); salva NVS se houver
     *   valor residual que tenha escapado do zeroing em carregar_lamps_de_nvs. */
    for (int m = 0; m < MAX_MESAS; m++) {
        if (mesa_modo[m] == MODO_PERSONALIZADO) {
            if (mesa_R[m]==0 && mesa_G[m]==0 && mesa_B[m]==0)
                mesa_R[m] = mesa_G[m] = mesa_B[m] = 255;
        } else {
            if (mesa_R[m]!=0 || mesa_G[m]!=0 || mesa_B[m]!=0) {
                mesa_R[m] = mesa_G[m] = mesa_B[m] = 0;
                salvar_lamps_em_nvs();
                ESP_LOGI(TAG, "🧹 Mesa %d: RGB zerado na NVS (modo não-personalizado)", m+1);
            }
        }
    }

    vTaskDelay(pdMS_TO_TICKS(100));
    if (!mqtt_connected) ESP_LOGW(TAG, "⚠️ MQTT não conectou, seguindo mesmo assim.");
    else ESP_LOGI(TAG, "✅ MQTT conectado!");

    /* Restaura cor/modo salvo em cada mesa */
    for (int m = 0; m < MAX_MESAS; m++) {
        if (mesa_lamp_count[m] == 0) continue;
        
        if (mesa_modo[m] == MODO_PERSONALIZADO) {
            uint8_t r = mesa_R[m], g = mesa_G[m], b = mesa_B[m];
            if (r >= 235 && g >= 235 && b >= 235) {
                uint16_t ct_branco = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
                ESP_LOGI(TAG, "🎨 Mesa %d: Restaurando branco → CT circadiano %d mireds (~%dK)",
                    m+1, ct_branco, (int)(1000000.0f / ct_branco + 0.5f));
                zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=m, .mireds=ct_branco });
                mesa_cct_aplicada[m] = ct_branco;
            } else {
                uint16_t x, y;
                rgb_to_xy(r, g, b, &x, &y);
                ESP_LOGI(TAG, "🎨 Mesa %d: Restaurando RGB (%d,%d,%d)", m+1, r, g, b);
                zb_send((zb_cmd_t){ .type=CMD_COLOR_XY, .mesa=m, .x=x, .y=y });
            }
        } else {
            uint16_t ct;
            ct = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
            ESP_LOGI(TAG, "🌡️ Mesa %d: Modo %s → CT circadiano %d mireds (~%dK) [%02d:%02d]",
                m+1, mesa_modo[m]==MODO_TRABALHO?"Trabalho":"Leitura",
                ct, (int)(1000000.0f / ct + 0.5f),
                rtc_current.hour, rtc_current.min);
            zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=m, .mireds=ct });
            mesa_cct_aplicada[m] = ct;
        }
        vTaskDelay(pdMS_TO_TICKS(500));
        
        /* Envia CMD_LEVEL no boot para TODOS os modos (inclusive Personalizado).
           Garante que as duas lâmpadas da mesa iniciem com o mesmo brilho. */
        for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
            if (lampadas_mesas[m][l].short_addr == 0) continue;
            if (lampadas_mesas[m][l].current_level < BRILHO_MINIMO ||
                lampadas_mesas[m][l].current_level > BRILHO_MAXIMO) {
                lampadas_mesas[m][l].current_level = BRILHO_INICIAL;
            }
        }
        zb_send((zb_cmd_t){ .type=CMD_LEVEL, .mesa=m, .level=(uint8_t)lampadas_mesas[m][0].current_level });
        vTaskDelay(pdMS_TO_TICKS(500));
        
        if (mqtt_connected) {
            char t[32];
            snprintf(t, sizeof(t), "mesa%d/modo", m+1);
            const char *modo_str = mesa_modo[m]==MODO_TRABALHO?"trabalho":
                                   mesa_modo[m]==MODO_PERSONALIZADO?"personalizado":"leitura";
            esp_mqtt_client_publish(mqtt_client, t, modo_str, 0, 1, 1);
        }
        /* Marca brilho para publicar no dashboard no primeiro ciclo do loop */
        pending_brilho[m] = lampadas_mesas[m][0].current_level;
    }

    /* Lê status inicial */
    for (int m = 0; m < MAX_MESAS; m++)
        for (int l = 0; l < LAMPADAS_POR_MESA; l++)
            if (lampadas_mesas[m][l].short_addr != 0 && lampadas_mesas[m][l].short_addr != 0xFFFF) {
                esp_zb_read_attr(lampadas_mesas[m][l].short_addr, lampadas_mesas[m][l].endpoint,
                    ESP_ZB_ZCL_CLUSTER_ID_ON_OFF, ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);
                vTaskDelay(pdMS_TO_TICKS(400));
            }
    for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++)
        if (tomadas[i].short_addr != 0 && tomadas[i].short_addr != 0xFFFF) {
            esp_zb_read_attr(tomadas[i].short_addr, tomadas[i].endpoint,
                ESP_ZB_ZCL_CLUSTER_ID_ON_OFF, ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);
            vTaskDelay(pdMS_TO_TICKS(400));
        }

    /* Aguarda confirmação de status (status_lido == true) com timeout */
    #define STATUS_CHECK_INTERVAL_MS  200
    #define STATUS_TIMEOUT_MS         3000
    #define STATUS_MAX_RETRIES        2

    for (int tentativa = 0; tentativa <= STATUS_MAX_RETRIES; tentativa++) {
        /* Espera até timeout ou todos responderem */
        int elapsed = 0;
        while (elapsed < STATUS_TIMEOUT_MS) {
            bool todos_lidos = true;
            for (int m = 0; m < MAX_MESAS; m++)
                for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                    if (lampadas_mesas[m][l].short_addr != 0 &&
                        lampadas_mesas[m][l].short_addr != 0xFFFF &&
                        !lampadas_mesas[m][l].status_lido)
                        todos_lidos = false;
            for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++)
                if (tomadas[i].short_addr != 0 &&
                    tomadas[i].short_addr != 0xFFFF &&
                    !tomadas[i].status_lido)
                    todos_lidos = false;

            if (todos_lidos) {
                ESP_LOGI(TAG, "✅ Status real confirmado de todos os dispositivos");
                break;
            }
            vTaskDelay(pdMS_TO_TICKS(STATUS_CHECK_INTERVAL_MS));
            elapsed += STATUS_CHECK_INTERVAL_MS;
        }

        /* Verifica quem não respondeu */
        bool algum_pendente = false;
        for (int m = 0; m < MAX_MESAS; m++)
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0 &&
                    lampadas_mesas[m][l].short_addr != 0xFFFF &&
                    !lampadas_mesas[m][l].status_lido) {
                    algum_pendente = true;
                    if (tentativa < STATUS_MAX_RETRIES) {
                        ESP_LOGW(TAG, "⚠️ %s não respondeu (tentativa %d/%d), reenviando...",
                            lampadas_mesas[m][l].name, tentativa + 1, STATUS_MAX_RETRIES);
                        esp_zb_read_attr(lampadas_mesas[m][l].short_addr,
                            lampadas_mesas[m][l].endpoint,
                            ESP_ZB_ZCL_CLUSTER_ID_ON_OFF, ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);
                        vTaskDelay(pdMS_TO_TICKS(400));
                    } else {
                        ESP_LOGE(TAG, "❌ %s sem resposta após %d tentativas — status pode estar incorreto!",
                            lampadas_mesas[m][l].name, STATUS_MAX_RETRIES);
                    }
                }
        for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++)
            if (tomadas[i].short_addr != 0 &&
                tomadas[i].short_addr != 0xFFFF &&
                !tomadas[i].status_lido) {
                algum_pendente = true;
                if (tentativa < STATUS_MAX_RETRIES) {
                    ESP_LOGW(TAG, "⚠️ %s não respondeu (tentativa %d/%d), reenviando...",
                        tomadas[i].name, tentativa + 1, STATUS_MAX_RETRIES);
                    esp_zb_read_attr(tomadas[i].short_addr, tomadas[i].endpoint,
                        ESP_ZB_ZCL_CLUSTER_ID_ON_OFF, ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);
                    vTaskDelay(pdMS_TO_TICKS(400));
                } else {
                    ESP_LOGE(TAG, "❌ %s sem resposta após %d tentativas — status pode estar incorreto!",
                        tomadas[i].name, STATUS_MAX_RETRIES);
                }
            }

        if (!algum_pendente) break;  /* Todos OK, sai do loop de retentativas */
    }

    /* ========== FASE 2: Verifica cor de lâmpadas que falharam On/Off (até 15 tentativas) ========== */
    {
        int lamps_pendentes = 0;
        for (int m = 0; m < MAX_MESAS; m++)
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0 &&
                    lampadas_mesas[m][l].short_addr != 0xFFFF &&
                    !lampadas_mesas[m][l].status_lido)
                    lamps_pendentes++;

        if (lamps_pendentes > 0) {
            ESP_LOGI(TAG, "📋 Fase 2: Verificando cor de %d lâmpada(s) pendente(s)...", lamps_pendentes);
            #define COLOR_MAX_RETRIES 15

            for (int tentativa = 1; tentativa <= COLOR_MAX_RETRIES; tentativa++) {
                bool alguma_pendente = false;
                for (int m = 0; m < MAX_MESAS; m++)
                    for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                        if (lampadas_mesas[m][l].short_addr == 0 ||
                            lampadas_mesas[m][l].short_addr == 0xFFFF ||
                            lampadas_mesas[m][l].status_lido) continue;
                        alguma_pendente = true;
                        if (mesa_modo[m] == MODO_PERSONALIZADO)
                            esp_zb_read_attr(lampadas_mesas[m][l].short_addr,
                                lampadas_mesas[m][l].endpoint,
                                ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL, 0x0003);
                        else
                            esp_zb_read_attr(lampadas_mesas[m][l].short_addr,
                                lampadas_mesas[m][l].endpoint,
                                ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL, 0x0007);
                        vTaskDelay(pdMS_TO_TICKS(400));
                    }
                if (!alguma_pendente) {
                    ESP_LOGI(TAG, "✅ Fase 2: Todas confirmadas!");
                    break;
                }
                /* Espera respostas */
                vTaskDelay(pdMS_TO_TICKS(2000));
                /* Progresso a cada 5 tentativas */
                if (tentativa % 5 == 0 || tentativa == COLOR_MAX_RETRIES) {
                    int restante = 0;
                    for (int m = 0; m < MAX_MESAS; m++)
                        for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                            if (lampadas_mesas[m][l].short_addr != 0 &&
                                lampadas_mesas[m][l].short_addr != 0xFFFF &&
                                !lampadas_mesas[m][l].status_lido)
                                restante++;
                    if (restante == 0) {
                        ESP_LOGI(TAG, "✅ Fase 2: Todas confirmadas!");
                        break;
                    }
                    ESP_LOGW(TAG, "📋 Fase 2: tentativa %d/%d — %d pendente(s)",
                        tentativa, COLOR_MAX_RETRIES, restante);
                }
            }
        }
    }

    /* Dispositivos que não responderam são tratados como desligados e offline */
    for (int m = 0; m < MAX_MESAS; m++)
        for (int l = 0; l < LAMPADAS_POR_MESA; l++)
            if (lampadas_mesas[m][l].short_addr != 0 &&
                lampadas_mesas[m][l].short_addr != 0xFFFF &&
                !lampadas_mesas[m][l].status_lido) {
                lampadas_mesas[m][l].is_on = false;
                lampadas_mesas[m][l].online = false;
                lampadas_mesas[m][l].last_seen_ts = 1; /* != 0: habilita watchdog futuro */
                ESP_LOGW(TAG, "🔒 %s → OFFLINE (sem resposta no boot)", lampadas_mesas[m][l].name);
            }
    for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++)
        if (tomadas[i].short_addr != 0 &&
            tomadas[i].short_addr != 0xFFFF &&
            !tomadas[i].status_lido) {
            tomadas[i].is_on = false;
            tomadas[i].online = false;
            tomadas[i].last_seen_ts = 1;
            ESP_LOGW(TAG, "🔒 %s → OFFLINE (sem resposta no boot)", tomadas[i].name);
        }

    vTaskDelay(pdMS_TO_TICKS(2000));
    ESP_LOGI(TAG, "✅ Controle ativo! Watchdog a cada %ds (timeout %dmin)",
        WATCHDOG_CHECK_MS / 1000, (int)(WATCHDOG_TIMEOUT_MS / 60000));
    esp_zb_device_registry();

    boot_init_done = true;
    ESP_LOGI(TAG, "✅ Boot init concluído, MQTT modo habilitado");

    while (true) {
        vTaskDelay(pdMS_TO_TICKS(1000));
        int64_t now_ms = esp_timer_get_time() / 1000;
        bool movimento_ativo = (now_ms - last_motion_ts) < TIMER_PIR_MS;
        bool estado_mudou = false;

        /* Publica brilho pendente no dashboard (MQTT está up neste ponto) */
        if (mqtt_connected) {
            for (int m = 0; m < MAX_MESAS; m++) {
                if (pending_brilho[m] >= 0) {
                    char bt[32]; char bv[8];
                    snprintf(bt, sizeof(bt), "mesa%d/brilho/estado", m+1);
                    snprintf(bv, sizeof(bv), "%d", pending_brilho[m]);
                    esp_mqtt_client_publish(mqtt_client, bt, bv, 0, 0, 0);
                    pending_brilho[m] = -1;
                }
            }
        }

        /* ====== WATCHDOG DE CONECTIVIDADE (verifica a cada 1 min) ===========
         * Passo 1: silencioso por WATCHDOG_TIMEOUT_MS → envia read_attr probe,
         *          marca probe_pending — NÃO altera is_on ainda.
         * Passo 2: probe_pending + sem resposta por WATCHDOG_PROBE_TIMEOUT_MS
         *          → aí sim marca offline e publica OFF.
         * Isso evita falsos OFF em lâmpadas que simplesmente não enviaram
         * reports (EweLink frequentemente ignora configure_reporting).        */
        if ((now_ms - last_watchdog_ts) >= WATCHDOG_CHECK_MS) {
            bool mudou = false;

            for (int m = 0; m < MAX_MESAS; m++) {
                for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                    lamp_device_t *lp = &lampadas_mesas[m][l];
                    if (lp->short_addr == 0 || lp->short_addr == 0xFFFF) continue;
                    if (lp->last_seen_ts == 0) continue; /* nunca configurada */

                    /* Passo 2: probe enviada, sem resposta → offline */
                    if (lp->probe_pending &&
                        (now_ms - lp->probe_sent_ts) >= WATCHDOG_PROBE_TIMEOUT_MS) {
                        lp->probe_pending = false;
                        lp->online = false;
                        if (lp->is_on) { lp->is_on = false; mudou = true; }
                        ESP_LOGE(TAG, "❌ %s não respondeu ao probe → offline!", lp->name);
                        if (mqtt_connected) {
                            char t[48], alerta[128];
                            snprintf(t, sizeof(t), "mesa%d/lamp%d/estado", m+1, l+1);
                            esp_mqtt_client_publish(mqtt_client, t, "off", 0, 1, 1);
                            snprintf(alerta, sizeof(alerta),
                                "Mesa %d: %s sem resposta — possível falha!", m+1, lp->name);
                            esp_mqtt_client_publish(mqtt_client, "esp32/alerta", alerta, 0, 0, 0);
                        }
                        continue;
                    }

                    /* Passo 1: silencioso por muito tempo → envia probe */
                    if (!lp->probe_pending &&
                        (now_ms - lp->last_seen_ts) >= WATCHDOG_TIMEOUT_MS) {
                        lp->probe_pending = true;
                        lp->probe_sent_ts = now_ms;
                        ESP_LOGW(TAG, "🔍 %s silenciosa há >%dmin — enviando probe...",
                            lp->name, (int)(WATCHDOG_TIMEOUT_MS / 60000));
                        zb_send((zb_cmd_t){
                            .type      = CMD_READ_ONOFF,
                            .short_addr = lp->short_addr,
                            .endpoint  = lp->endpoint });
                    }
                }
            }

            for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++) {
                tomada_device_t *td = &tomadas[i];
                if (td->short_addr == 0 || td->short_addr == 0xFFFF) continue;
                if (td->last_seen_ts == 0) continue; /* nunca configurada */

                /* Passo 2 */
                if (td->probe_pending &&
                    (now_ms - td->probe_sent_ts) >= WATCHDOG_PROBE_TIMEOUT_MS) {
                    td->probe_pending = false;
                    td->online = false;
                    if (td->is_on) { td->is_on = false; mudou = true; }
                    ESP_LOGE(TAG, "❌ %s não respondeu ao probe → offline!", td->name);
                    if (mqtt_connected) {
                        char et[32], alerta[128];
                        snprintf(et, sizeof(et), "tomada%d/estado", i+1);
                        esp_mqtt_client_publish(mqtt_client, et, "off", 0, 1, 1);
                        snprintf(alerta, sizeof(alerta),
                            "%s sem resposta — possível falha!", td->name);
                        esp_mqtt_client_publish(mqtt_client, "esp32/alerta", alerta, 0, 0, 0);
                    }
                    continue;
                }

                /* Passo 1 */
                if (!td->probe_pending &&
                    (now_ms - td->last_seen_ts) >= WATCHDOG_TIMEOUT_MS) {
                    td->probe_pending = true;
                    td->probe_sent_ts = now_ms;
                    ESP_LOGW(TAG, "🔍 %s silenciosa há >%dmin — enviando probe...",
                        td->name, (int)(WATCHDOG_TIMEOUT_MS / 60000));
                    zb_send((zb_cmd_t){
                        .type      = CMD_READ_ONOFF,
                        .short_addr = td->short_addr,
                        .endpoint  = td->endpoint });
                }
            }

            if (mudou) esp_zb_device_registry();
            last_watchdog_ts = now_ms;
        }

        /* ====== LOOP POR MESA (ON/OFF + BRILHO) ====== */
        for (int m = 0; m < MAX_MESAS; m++) {
            if (mesa_lamp_count[m] == 0) continue;

            /* Ignora mesa sem nenhuma lâmpada verificada */
            bool mesa_verificada = false;
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0 &&
                    lampadas_mesas[m][l].short_addr != 0xFFFF &&
                    lampadas_mesas[m][l].status_lido) { mesa_verificada = true; break; }
            if (!mesa_verificada) continue;

            /* Presença ativa (payload 1 de mesaN/ocupado) OU hold de 30 s
             * após a última detecção — espelha a lógica do Node-RED. */
            bool keep_on = mesa_ocupada[m] ||
                           ((now_ms - last_prox_mesa_ts[m]) < TIMER_PROX_MS);

            bool mesa_esta_on = false;
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0 && lampadas_mesas[m][l].is_on) { 
					mesa_esta_on = true; 
					break; 
				}

            if (keep_on && !mesa_esta_on) {
                ESP_LOGI(TAG, "💡 Ligando Mesa_%d (proximidade)", m + 1);
                zb_send((zb_cmd_t){ .type=CMD_ONOFF, .mesa=m, .on=true });
                estado_mudou = true;
            } else if (!keep_on && mesa_esta_on) {
                ESP_LOGI(TAG, "🌑 Desligando Mesa_%d", m + 1);
                zb_send((zb_cmd_t){ .type=CMD_ONOFF, .mesa=m, .on=false });
                estado_mudou = true;
            }

            /* Recalcula estado */
            mesa_esta_on = false;
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (lampadas_mesas[m][l].short_addr != 0 && lampadas_mesas[m][l].is_on) { 
					mesa_esta_on = true; 
					break; 
				}
            
            if (!mesa_esta_on) continue;
            if ((now_ms - last_lux_adjust_ts_mesa[m]) <= INTERVALO_AJUSTE_LUX_MS) continue;
            if (mesa_lux[m] <= 0) continue;

            int ajuste = 0, target_min, target_max, target_lux;
            if (mesa_modo[m] == MODO_LEITURA) { 
				target_min=LEITURA_MIN_LUX; 
				target_max=LEITURA_MAX_LUX; 
				target_lux=LEITURA_TARGET_LUX; 
			}
            else if (mesa_modo[m] == MODO_TRABALHO) { 
				target_min=TRABALHO_MIN_LUX; 
				target_max=TRABALHO_MAX_LUX; 
				target_lux=TRABALHO_TARGET_LUX; 
			}
            else { 
				target_min=personalizado_min; 
				target_max=personalizado_max; 
				target_lux=personalizado_target; 
			}

            if (!mqtt_connected) { 
				ESP_LOGW(TAG, "⛔ Ajuste M%d — MQTT off", m+1);
			}
            else if ((now_ms - last_lux_update_mesa_ts[m]) > MAX_AGE_LUX_MS) { 
				ESP_LOGW(TAG, "⚠ Lux M%d desatualizado", m+1); 
			}
            else if (mesa_modo[m] == MODO_PERSONALIZADO) { 
				ajuste = 0; 
			}
            else { 
				ajuste = calcular_ajuste_brilho_18w(mesa_lux[m], target_min, target_max, target_lux); 
			}

            if (ajuste != 0) {
                int ref = lampadas_mesas[m][0].current_level;
                int novo = ref + ajuste;
                if (novo > BRILHO_MAXIMO) novo = BRILHO_MAXIMO;
                if (novo < BRILHO_MINIMO) novo = BRILHO_MINIMO;
                if (novo != ref) {
                    ESP_LOGI(TAG, "🔆 M%d: Lux=%.1f | %d→%d (%+d)", m+1, mesa_lux[m], ref, novo, ajuste);
                    zb_send((zb_cmd_t){ .type=CMD_LEVEL, .mesa=m, .level=(uint8_t)novo });
                    last_lux_adjust_ts_mesa[m] = now_ms;
                    salvar_lamps_em_nvs();
                    pending_brilho[m] = novo;  /* Será publicado no início do próximo ciclo */
                }
            }
        }

        /* ======== TOMADA (mesma lógica das auxiliares que funciona) ======== */
        if (tomada_count > 0) {
            /* Verifica se alguma mesa tem ocupância ativa (payload 1) ou hold ativo */
            bool alguma_mesa_proxima = false;
            for (int m = 0; m < MAX_MESAS; m++) {
                if (mesa_ocupada[m] || ((now_ms - last_prox_mesa_ts[m]) < TIMER_PROX_MS)) {
                    alguma_mesa_proxima = true;
                    break;
                }
            }
            
            /* Condição para manter tomada ligada: proximidade OU movimento */
            bool tomada_ativo = alguma_mesa_proxima || movimento_ativo;
            
            if (tomada_ativo) {
                last_tomada_ativo_ts = now_ms;
            }
            
            /* Mantém ligada se ativo OU se ainda não passou o timer de 30s */
            bool tomada_manter = tomada_ativo || ((now_ms - last_tomada_ativo_ts) < TIMER_TOMADA_MS);
            
            /* Verifica se precisa ligar ou desligar */
            bool precisa_ligar = false, precisa_desligar = false;
            for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++) {
                if (tomadas[i].short_addr == 0 || tomadas[i].short_addr == 0xFFFF) continue;
                if (tomada_manter && !tomadas[i].is_on) precisa_ligar = true;
                if (!tomada_manter && tomadas[i].is_on) precisa_desligar = true;
            }
            
            /* LIGAR — usa fila Zigbee */
            if (precisa_ligar) {
                for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++) {
                    if (tomadas[i].short_addr == 0 || tomadas[i].short_addr == 0xFFFF) continue;
                    if (!tomadas[i].is_on) {
                        ESP_LOGI(TAG, "🔌 Tomada_%d ON", i + 1);
                        zb_send((zb_cmd_t){ .type=CMD_TOMADA,
                                            .short_addr=tomadas[i].short_addr,
                                            .endpoint=tomadas[i].endpoint, .on=true });
                        tomadas[i].is_on = true;
                        if (mqtt_connected) {
                            char et[32];
                            snprintf(et, sizeof(et), "tomada%d/estado", i + 1);
                            esp_mqtt_client_publish(mqtt_client, et, "on", 0, 1, 1);
                        }
                        estado_mudou = true;
                        vTaskDelay(pdMS_TO_TICKS(900));
                    }
                }
            }
            
            /* DESLIGAR (30s sem atividade) */
            if (precisa_desligar) {
                ESP_LOGI(TAG, "⏰ 30s sem atividade — desligando tomada");
                for (int i = 0; i < tomada_count && i < MAX_TOMADAS; i++) {
                    if (tomadas[i].short_addr == 0 || tomadas[i].short_addr == 0xFFFF) continue;
                    if (tomadas[i].is_on) {
                        ESP_LOGI(TAG, "🔌 Tomada_%d OFF", i + 1);
                        zb_send((zb_cmd_t){ .type=CMD_TOMADA,
                                            .short_addr=tomadas[i].short_addr,
                                            .endpoint=tomadas[i].endpoint, .on=false });
                        tomadas[i].is_on = false;
                        if (mqtt_connected) {
                            char et[32];
                            snprintf(et, sizeof(et), "tomada%d/estado", i + 1);
                            esp_mqtt_client_publish(mqtt_client, et, "off", 0, 1, 1);
                        }
                        estado_mudou = true;
                        vTaskDelay(pdMS_TO_TICKS(900));
                    }
                }
            }
        }

        /* ====== ATUALIZAÇÃO CCT CIRCADIANA (a cada CCT_CHECK_INTERVAL_MS) ====== */
        if (rtc_ok && (now_ms - last_cct_check_ts) >= CCT_CHECK_INTERVAL_MS) {
            last_cct_check_ts = now_ms;
            if (rtc_read_time(&rtc_current)) {
                uint16_t cct_novo = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
                for (int m = 0; m < MAX_MESAS; m++) {
                    if (mesa_lamp_count[m] == 0) continue;
                    if (mesa_modo[m] == MODO_PERSONALIZADO) continue;  /* nunca toca RGB */

                    /* Só reenvia se a diferença for relevante (evita tráfego desnecessário) */
                    int diff = (int)cct_novo - (int)mesa_cct_aplicada[m];
                    if (diff < 0) diff = -diff;
                    if (diff < CCT_MIRED_THRESHOLD) continue;

                    /* Verifica se a mesa está ligada */
                    bool mesa_esta_on = false;
                    for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                        if (lampadas_mesas[m][l].short_addr != 0 && lampadas_mesas[m][l].is_on) {
                            mesa_esta_on = true; break;
                        }
                    if (!mesa_esta_on) {
                        /* Mesa desligada: salva o valor para quando ligar */
                        mesa_cct_aplicada[m] = cct_novo;
                        continue;
                    }

                    int kelvin_aprox = (int)(1000000.0f / (float)cct_novo + 0.5f);
                    ESP_LOGI(TAG, "🌡️ CCT M%d: %d→%d mireds (~%dK) [%02d:%02d]",
                        m+1, mesa_cct_aplicada[m], cct_novo, kelvin_aprox,
                        rtc_current.hour, rtc_current.min);
                    zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=m, .mireds=cct_novo });
                    mesa_cct_aplicada[m] = cct_novo;
                }
            } else {
                ESP_LOGW(TAG, "⚠️ RTC: falha na leitura periódica");
            }
        }

        /* Mostra tabela atualizada se algum estado On/Off mudou neste ciclo */
        if (estado_mudou) {
            esp_zb_device_registry();
        }
    }
}

/* ========== MQTT ========== */
static int mqtt_get_mesa_index(const char *topic)
{
    const char *p = strstr(topic, "mesa");
    if (p) { int n = p[4] - '0'; if (n >= 1 && n <= MAX_MESAS) return n - 1; }
    return -1;
}

static void processar_rgb_mesa(int idx, const char *data)
{
    int r, g, b;
    char clean[50];
    snprintf(clean, sizeof(clean), "%.49s", data);
    int j = 0;
    for (int i = 0; clean[i]; i++)
        if (clean[i]!=' ' && clean[i]!='\n' && clean[i]!='\r' && clean[i]!='\t')
            clean[j++] = clean[i];
    clean[j] = '\0';
    if (sscanf(clean, "%d,%d,%d", &r, &g, &b) != 3) return;
    r = r<0?0:(r>255?255:r); g = g<0?0:(g>255?255:g); b = b<0?0:(b>255?255:b);
    if (r==0 && g==0 && b==0) { r=255; g=255; b=255; }
    mesa_R[idx]=r; mesa_G[idx]=g; mesa_B[idx]=b;

    if (mesa_modo[idx] != MODO_PERSONALIZADO) {
        ESP_LOGI(TAG, "🎨 Mesa%d RGB → MODO_PERSONALIZADO", idx+1);
        mesa_modo[idx] = MODO_PERSONALIZADO;
        
        /* Publica "personalizado" com retain no tópico de modo.
           Isso atualiza a mensagem retida (antes era "leitura") e 
           sincroniza o dropdown do Node-RED, evitando que uma 
           reconexão MQTT re-entregue "leitura" e reverta a cor. */
        char modo_topic[32];
        snprintf(modo_topic, sizeof(modo_topic), "mesa%d/modo", idx+1);
        esp_mqtt_client_publish(mqtt_client, modo_topic, "personalizado", 0, 1, 1);
    }

    bool alguma_on = false;
    for (int l = 0; l < LAMPADAS_POR_MESA; l++)
        if (lampadas_mesas[idx][l].short_addr != 0 && lampadas_mesas[idx][l].is_on) { alguma_on = true; break; }

    if (alguma_on && mqtt_connected) {
        if (r >= 235 && g >= 235 && b >= 235) {
            uint16_t ct_branco = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
            ESP_LOGI(TAG, "🎨 Mesa%d branco → CT circadiano %d mireds (~%dK)",
                idx+1, ct_branco, (int)(1000000.0f / ct_branco + 0.5f));
            zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=idx, .mireds=ct_branco });
            mesa_cct_aplicada[idx] = ct_branco;
        } else {
            uint16_t x, y;
            rgb_to_xy(r, g, b, &x, &y);
            ESP_LOGI(TAG, "🎨 Mesa%d RGB: (%d,%d,%d) → XY=(%u,%u)", idx+1, r, g, b, x, y);
            zb_send((zb_cmd_t){ .type=CMD_COLOR_XY, .mesa=idx, .x=x, .y=y });
        }

        /* Calcula brilho pelo componente Value do HSV: max(R,G,B).
         * Extrai o brilho embutido na cor escolhida, garantindo que
         * as duas lâmpadas da mesa recebam o mesmo nível. */
        int vmax = r > g ? (r > b ? r : b) : (g > b ? g : b);
        uint8_t nivel_rgb = (uint8_t)((vmax * 254 + 127) / 255);
        if (nivel_rgb < BRILHO_MINIMO) nivel_rgb = BRILHO_MINIMO;
        ESP_LOGI(TAG, "💡 Mesa%d brilho do RGB (%d,%d,%d) → %d", idx+1, r, g, b, nivel_rgb);
        zb_send((zb_cmd_t){ .type=CMD_LEVEL, .mesa=idx, .level=nivel_rgb });
        pending_brilho[idx] = nivel_rgb;
    }
    salvar_lamps_em_nvs();
}

static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data)
{
    esp_mqtt_event_handle_t event = (esp_mqtt_event_handle_t)event_data;
    int64_t now = esp_timer_get_time() / 1000;

    switch ((esp_mqtt_event_id_t)event_id) {
    case MQTT_EVENT_CONNECTED:
        mqtt_connected = true;
        for (int i = 1; i <= MAX_MESAS; i++) {
            char t[64]; mesa_atual = i;
            snprintf(t,sizeof(t),"mesa%d/lux",i); esp_mqtt_client_subscribe(event->client,t,1);
            snprintf(t,sizeof(t),"mesa%d/ocupado",i); esp_mqtt_client_subscribe(event->client,t,1);
            snprintf(t,sizeof(t),"mesa%d/modo",i); esp_mqtt_client_subscribe(event->client,t,1);
            snprintf(t,sizeof(t),"mesa%d/personalizado/brilho",i); esp_mqtt_client_subscribe(event->client,t,1);
            snprintf(t,sizeof(t),"mesa%d/luz/rgb/set",i); esp_mqtt_client_subscribe(event->client,t,1);
        }
        esp_mqtt_client_subscribe(event->client, "ambiente/movimento", 1);
        for (int i = 1; i <= MAX_TOMADAS; i++) {
            char t[64];
            snprintf(t, sizeof(t), "tomada%d/set", i);
            esp_mqtt_client_subscribe(event->client, t, 1);
        }
        ESP_LOGI(TAG, "📌 MQTT conectado + inscrito");
        /* Publica "online" com retain — sobrescreve o LWT anterior */
		esp_mqtt_client_publish(event->client, "esp32/status", "online", 6, 1, 1);
        break;
    case MQTT_EVENT_DISCONNECTED:
        mqtt_connected = false;
        break;
    case MQTT_EVENT_DATA: {
        char topic[128], data[256];
        snprintf(topic, sizeof(topic), "%.*s", event->topic_len, event->topic);
        snprintf(data, sizeof(data), "%.*s", event->data_len, event->data);

        if (strcmp(topic, "ambiente/movimento") == 0) {
            movimento_presenca = (atoi(data) == 1);
            if (movimento_presenca) last_motion_ts = now;
            break;
        }
        
        /* ---- Tomadas ---- */
        if (strncmp(topic, "tomada", 6) == 0) {
            int t_idx = topic[6] - '1';  /* tomada1 → 0 */
            if (t_idx >= 0 && t_idx < MAX_TOMADAS && tomada_count > t_idx) {
                const char *t_sub = strchr(topic + 6, '/');
                if (t_sub && strcmp(t_sub, "/set") == 0) {
                    bool ligar = (strcasecmp(data, "on") == 0 || strcmp(data, "1") == 0);
                    bool desligar = (strcasecmp(data, "off") == 0 || strcmp(data, "0") == 0);
                    if (ligar || desligar) {
                        bool cmd_on = ligar;
                        ESP_LOGI(TAG, "🔌 Tomada %d → %s", t_idx+1, cmd_on ? "ON" : "OFF");
                        zb_send((zb_cmd_t){ .type=CMD_TOMADA,
                                            .short_addr=tomadas[t_idx].short_addr,
                                            .endpoint=tomadas[t_idx].endpoint,
                                            .on=cmd_on });
                        tomadas[t_idx].is_on = cmd_on;
                        /* Publica estado atual */
                        char estado_topic[32];
                        snprintf(estado_topic, sizeof(estado_topic), "tomada%d/estado", t_idx+1);
                        esp_mqtt_client_publish(mqtt_client, estado_topic, cmd_on ? "on" : "off", 0, 1, 1);
                        esp_zb_device_registry();
                    }
                }
            }
            break;
        }
        
        /* ---- Tópicos por mesa ---- */
        int idx = mqtt_get_mesa_index(topic);
        if (idx < 0 || idx >= MAX_MESAS) break;
        char prefix[16];
        snprintf(prefix, sizeof(prefix), "mesa%d/", idx+1);
        const char *sub = topic + strlen(prefix);

        if (strcmp(sub, "lux") == 0) { mesa_lux[idx] = atof(data); last_lux_update_mesa_ts[idx] = now; }
        else if (strcmp(sub, "ocupado") == 0) {
            /* Payload "1" = mesa ocupada, "0" = livre — fusão já feita no main.c */
            mesa_ocupada[idx] = (atoi(data) == 1);
            if (mesa_ocupada[idx]) last_prox_mesa_ts[idx] = now;
        }
        else if (strcmp(sub, "modo") == 0 && mesa_lamp_count[idx] > 0) {
            /* Ignora mensagens de modo durante o boot (INIT do Node-RED chega antes do ESP publicar o modo salvo) */
            if (!boot_init_done) {
                ESP_LOGI(TAG, "🖥 Mesa %d: Modo %s ignorado (boot)", idx+1, data);
                break;
            }
            modo_operacao_t novo_modo = mesa_modo[idx]; /* default: sem mudança */
            if (strcasecmp(data,"leitura")==0) novo_modo=MODO_LEITURA;
            else if (strcasecmp(data,"trabalho")==0) novo_modo=MODO_TRABALHO;
            else if (strcasecmp(data,"personalizado")==0) novo_modo=MODO_PERSONALIZADO;
            
            /* Ignora se o modo não mudou (ex: mensagem retida entregue novamente) */
            if (novo_modo == mesa_modo[idx]) {
                ESP_LOGI(TAG, "🖥 Mesa %d: Modo %s (sem mudança, ignorando)", idx+1, data);
                break;
            }
            
            modo_operacao_t ant = mesa_modo[idx];
            mesa_modo[idx] = novo_modo;
            ESP_LOGI(TAG, "🖥 Mesa %d: Modo → %s", idx+1, data);
            
            if (ant == MODO_PERSONALIZADO && mesa_modo[idx] != MODO_PERSONALIZADO) {
                uint16_t ct;
                ct = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
                ESP_LOGI(TAG, "🌡️ Mesa %d: Restaurando CT circadiano %d mireds (~%dK)",
                    idx+1, ct, (int)(1000000.0f / ct + 0.5f));
                zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=idx, .mireds=ct });
                mesa_cct_aplicada[idx] = ct;

                /* Limpa RGB: modo não é mais personalizado, NVS não deve
                 * persistir a cor anterior. (0,0,0) é tratado como "sem cor
                 * personalizada" em processar_rgb_mesa() e no boot da task.) */
                mesa_R[idx] = mesa_G[idx] = mesa_B[idx] = 0;
                ESP_LOGI(TAG, "🧹 Mesa %d: RGB zerado na memória (modo %s)", idx+1, data);
            }
            salvar_lamps_em_nvs();
        }
        else if (strcmp(sub, "personalizado/brilho") == 0 && mesa_lamp_count[idx] > 0) {
            int brilho = atoi(data);
            brilho = brilho<BRILHO_MINIMO?BRILHO_MINIMO:brilho>BRILHO_MAXIMO?BRILHO_MAXIMO:brilho;
            ESP_LOGI(TAG, "🔆 Mesa %d brilho manual = %d", idx+1, brilho);
            zb_send((zb_cmd_t){ .type=CMD_LEVEL, .mesa=idx, .level=(uint8_t)brilho });
        }
        else if (strcmp(sub, "luz/rgb/set") == 0 && mesa_lamp_count[idx] > 0) {
            processar_rgb_mesa(idx, data);
        }
        break;
    }
    case MQTT_EVENT_ERROR:
        ESP_LOGE(TAG, "❌ MQTT erro: %d", event->error_handle->error_type);
        break;
    default: break;
    }
}

static void mqtt_app_start(void)
{
    esp_mqtt_client_config_t cfg = {
        .broker.address.uri = MQTT_BROKER_URI,
        .session.keepalive = 20,
        .session.disable_clean_session = false,
        //.network.timeout_ms = 1000,
        //.network.reconnect_timeout_ms = 500,
        .network.timeout_ms = 2500,
		.network.reconnect_timeout_ms = 2000,
        .network.refresh_connection_after_ms = 0,
        /* LWT: broker publica "offline" automaticamente se o ESP32 cair */
        .session.last_will.topic   = "esp32/status",
        .session.last_will.msg     = "offline",
        .session.last_will.msg_len = 7,
        .session.last_will.qos     = 1,
        .session.last_will.retain  = 1,
    };
    mqtt_client = esp_mqtt_client_init(&cfg);
    esp_mqtt_client_register_event(mqtt_client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(mqtt_client);
}

/* ========== WiFi ========== */
static void wifi_event_handler(void* arg, esp_event_base_t eb, int32_t eid, void* ed)
{
    if (eb == WIFI_EVENT && eid == WIFI_EVENT_STA_START) { wifi_connected = false; esp_wifi_connect(); }
    else if (eb == WIFI_EVENT && eid == WIFI_EVENT_STA_DISCONNECTED) {
        //wifi_connected = false; vTaskDelay(pdMS_TO_TICKS(800)); esp_wifi_connect();
        wifi_connected = false; vTaskDelay(pdMS_TO_TICKS(100)); esp_wifi_connect();
    }
    else if (eb == IP_EVENT && eid == IP_EVENT_STA_GOT_IP) {
        wifi_connected = true;
        ip_event_got_ip_t* ev = (ip_event_got_ip_t*)ed;
        ESP_LOGI(TAG, "✅ WiFi: " IPSTR, IP2STR(&ev->ip_info.ip));
        if (!mqtt_client) mqtt_app_start();
    }
}

static void wifi_init_sta(void)
{
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_sta();
    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    cfg.ampdu_tx_enable = 0; cfg.ampdu_rx_enable = 0;
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));
    ESP_ERROR_CHECK(esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL));
    ESP_ERROR_CHECK(esp_event_handler_register(IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL));
    wifi_config_t wc = { .sta = { .ssid = WIFI_SSID, .password = WIFI_PASS, .threshold.authmode = WIFI_AUTH_WPA2_PSK, .listen_interval = 3 } };
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wc));
    ESP_ERROR_CHECK(esp_wifi_set_ps(WIFI_PS_NONE));
    ESP_ERROR_CHECK(esp_wifi_start());
}

/* ========== ZIGBEE HANDLERS ========== */
static esp_err_t zb_action_handler(esp_zb_core_action_callback_id_t callback_id, const void *message)
{
    if (callback_id == ESP_ZB_CORE_CMD_READ_ATTR_RESP_CB_ID) {
        esp_zb_zcl_cmd_read_attr_resp_message_t *resp = (esp_zb_zcl_cmd_read_attr_resp_message_t *)message;
        if (resp->info.status == ESP_ZB_ZCL_STATUS_SUCCESS) {
            esp_zb_zcl_read_attr_resp_variable_t *var = resp->variables;
            if (var && resp->info.cluster == ESP_ZB_ZCL_CLUSTER_ID_ON_OFF &&
                var->attribute.id == ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID) {
                bool state = *(bool*)var->attribute.data.value;
                int64_t now_seen = esp_timer_get_time() / 1000;
                for (int m = 0; m < MAX_MESAS; m++)
                    for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                        if (lampadas_mesas[m][l].short_addr == resp->info.src_address.u.short_addr) {
                            bool old_state = lampadas_mesas[m][l].is_on;
                            lampadas_mesas[m][l].is_on = state;
                            lampadas_mesas[m][l].status_lido = true;
                            lampadas_mesas[m][l].online = true;
                            lampadas_mesas[m][l].last_seen_ts = now_seen;
                            lampadas_mesas[m][l].probe_pending = false;
                            if (state != old_state && boot_init_done) {
                                ESP_LOGW(TAG, "🔍 ZCL: %s mudou %s → %s (mudança externa!)",
                                    lampadas_mesas[m][l].name, old_state?"ON":"OFF", state?"ON":"OFF");
                                if (mqtt_connected) {
                                    char t[48];
                                    snprintf(t, sizeof(t), "mesa%d/lamp%d/estado", m+1, l+1);
                                    esp_mqtt_client_publish(mqtt_client, t, state?"on":"off", 0, 1, 1);
                                }
                                esp_zb_device_registry();
                            } else {
                                ESP_LOGI(TAG, "✅ %s = %s", lampadas_mesas[m][l].name, state?"ON":"OFF");
                            }
                            return ESP_OK;
                        }
                for (int i = 0; i < MAX_TOMADAS; i++)
                    if (tomadas[i].short_addr == resp->info.src_address.u.short_addr) {
                        bool old_state = tomadas[i].is_on;
                        tomadas[i].is_on = state;
                        tomadas[i].status_lido = true;
                        tomadas[i].online = true;
                        tomadas[i].last_seen_ts = now_seen;
                        tomadas[i].probe_pending = false;
                        if (state != old_state && boot_init_done) {
                            ESP_LOGW(TAG, "🔍 ZCL: %s mudou %s → %s (mudança externa!)",
                                tomadas[i].name, old_state?"ON":"OFF", state?"ON":"OFF");
                            if (mqtt_connected) {
                                char et[32];
                                snprintf(et, sizeof(et), "tomada%d/estado", i+1);
                                esp_mqtt_client_publish(mqtt_client, et, state?"on":"off", 0, 1, 1);
                            }
                            esp_zb_device_registry();
                        } else {
                            ESP_LOGI(TAG, "✅ %s = %s", tomadas[i].name, state?"ON":"OFF");
                        }
                        return ESP_OK;
                    }
            }
            /* ── Confirmação de CMD_COLOR_XY via leitura de CurrentX (0x0003) ── */
            if (var && resp->info.cluster == ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL &&
                var->attribute.id == 0x0003) {
                int64_t now_seen = esp_timer_get_time() / 1000;
                for (int m = 0; m < MAX_MESAS; m++)
                    for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                        if (lampadas_mesas[m][l].short_addr == resp->info.src_address.u.short_addr) {
                            lampadas_mesas[m][l].color_confirmado = true;
                            lampadas_mesas[m][l].status_lido = true;
                            lampadas_mesas[m][l].is_on = true;
                            lampadas_mesas[m][l].online = true;
                            lampadas_mesas[m][l].last_seen_ts = now_seen;
                            ESP_LOGI(TAG, "✅ %s XY confirmado (CurrentX=%u)",
                                lampadas_mesas[m][l].name,
                                (var->attribute.data.value ?
                                    *(uint16_t*)var->attribute.data.value : 0));
                            return ESP_OK;
                        }
            }
            /* ── Resposta de Color Temperature (0x0007) ── */
            if (var && resp->info.cluster == ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL &&
                var->attribute.id == 0x0007) {
                int64_t now_seen = esp_timer_get_time() / 1000;
                for (int m = 0; m < MAX_MESAS; m++)
                    for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                        if (lampadas_mesas[m][l].short_addr == resp->info.src_address.u.short_addr) {
                            bool was_off = !lampadas_mesas[m][l].is_on;
                            lampadas_mesas[m][l].status_lido = true;
                            lampadas_mesas[m][l].is_on = true;  /* Respondeu CT → está ON */
                            lampadas_mesas[m][l].color_confirmado = true;
                            lampadas_mesas[m][l].online = true;
                            lampadas_mesas[m][l].last_seen_ts = now_seen;
                            if (was_off && boot_init_done) {
                                ESP_LOGW(TAG, "🔍 ZCL: %s voltou! (CT=%u)",
                                    lampadas_mesas[m][l].name,
                                    (var->attribute.data.value ?
                                        *(uint16_t*)var->attribute.data.value : 0));
                                if (mqtt_connected) {
                                    char t[48];
                                    snprintf(t, sizeof(t), "mesa%d/lamp%d/estado", m+1, l+1);
                                    esp_mqtt_client_publish(mqtt_client, t, "on", 0, 1, 1);
                                }
                                esp_zb_device_registry();
                            } else {
                                ESP_LOGI(TAG, "✅ %s viva (CT=%u)",
                                    lampadas_mesas[m][l].name,
                                    (var->attribute.data.value ?
                                        *(uint16_t*)var->attribute.data.value : 0));
                            }
                            return ESP_OK;
                        }
            }
        }
    }

    /* ---- Attribute Report (enviado pela lâmpada/tomada quando estado muda) ---- */
    if (callback_id == ESP_ZB_CORE_REPORT_ATTR_CB_ID) {
        esp_zb_zcl_report_attr_message_t *report = (esp_zb_zcl_report_attr_message_t *)message;
        if (report->status != ESP_ZB_ZCL_STATUS_SUCCESS) return ESP_OK;

        uint16_t src_addr = report->src_address.u.short_addr;
        uint16_t cluster  = report->cluster;
        uint16_t attr_id  = report->attribute.id;

        /* --- Lâmpadas de mesa --- */
        for (int m = 0; m < MAX_MESAS; m++) {
            for (int l = 0; l < LAMPADAS_POR_MESA; l++) {
                if (lampadas_mesas[m][l].short_addr != src_addr) continue;

                if (cluster == ESP_ZB_ZCL_CLUSTER_ID_ON_OFF &&
                    attr_id == ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID) {
                    bool state     = *(bool *)report->attribute.data.value;
                    bool old_state = lampadas_mesas[m][l].is_on;
                    lampadas_mesas[m][l].is_on = state;
                    lampadas_mesas[m][l].online = true;
                    lampadas_mesas[m][l].last_seen_ts = esp_timer_get_time() / 1000;

                    if (state != old_state) {
                        ESP_LOGW(TAG, "📋 REPORT: %s → %s (era %s)",
                            lampadas_mesas[m][l].name, state?"ON":"OFF", old_state?"ON":"OFF");
                        if (mqtt_connected) {
                            char t[48]; 
                            snprintf(t, sizeof(t), "mesa%d/lamp%d/estado", m+1, l+1);
                            esp_mqtt_client_publish(mqtt_client, t, state?"on":"off", 0, 1, 1);
                        }
                        esp_zb_device_registry();
                    } else {
                        ESP_LOGI(TAG, "📋 Heartbeat: %s = %s", lampadas_mesas[m][l].name, state?"ON":"OFF");
                    }
                }
                else if (cluster == ESP_ZB_ZCL_CLUSTER_ID_LEVEL_CONTROL &&
                         attr_id == ESP_ZB_ZCL_ATTR_LEVEL_CONTROL_CURRENT_LEVEL_ID) {
                    uint8_t level     = *(uint8_t *)report->attribute.data.value;
                    uint8_t old_level = lampadas_mesas[m][l].current_level;
                    lampadas_mesas[m][l].current_level = level;
                    lampadas_mesas[m][l].online = true;
                    lampadas_mesas[m][l].last_seen_ts = esp_timer_get_time() / 1000;

                    if (level != old_level) {
                        ESP_LOGW(TAG, "📋 REPORT: %s Level %d → %d",
                            lampadas_mesas[m][l].name, old_level, level);
                        /* Publica o nível real no dashboard */
                        if (mqtt_connected) {
                            char t[48]; char v[8];
                            snprintf(t, sizeof(t), "mesa%d/brilho/estado", m+1);
                            snprintf(v, sizeof(v), "%d", level);
                            esp_mqtt_client_publish(mqtt_client, t, v, 0, 0, 0);
                        }
                    }
                }
                /* ── Confirmação de CMD_COLOR_TEMP via report de ColorTemperature ── */
                else if (cluster == ESP_ZB_ZCL_CLUSTER_ID_COLOR_CONTROL &&
                         attr_id == 0x0007) {   /* ColorTemperatureMireds */
                    uint16_t cct = *(uint16_t *)report->attribute.data.value;
                    lampadas_mesas[m][l].color_confirmado = true;
                    lampadas_mesas[m][l].online = true;
                    lampadas_mesas[m][l].last_seen_ts = esp_timer_get_time() / 1000;
                    ESP_LOGI(TAG, "✅ REPORT: %s ColorTemp = %d mireds (~%dK)",
                        lampadas_mesas[m][l].name, cct,
                        (int)(1000000.0f / (float)cct + 0.5f));
                    if (mqtt_connected) {
                        char t[48]; char v[8];
                        snprintf(t, sizeof(t), "mesa%d/lamp%d/cct", m+1, l+1);
                        snprintf(v, sizeof(v), "%d", cct);
                        esp_mqtt_client_publish(mqtt_client, t, v, 0, 0, 0);
                    }
                }
                return ESP_OK;
            }
        }

        /* --- Tomadas (só On/Off) --- */
        for (int i = 0; i < MAX_TOMADAS; i++) {
            if (tomadas[i].short_addr != src_addr) continue;
            if (cluster == ESP_ZB_ZCL_CLUSTER_ID_ON_OFF &&
                attr_id == ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID) {
                bool state     = *(bool *)report->attribute.data.value;
                bool old_state = tomadas[i].is_on;
                tomadas[i].is_on = state;
                tomadas[i].online = true;
                tomadas[i].last_seen_ts = esp_timer_get_time() / 1000;
                if (state != old_state) {
                    ESP_LOGW(TAG, "📋 REPORT: %s → %s", tomadas[i].name, state?"ON":"OFF");
                    if (mqtt_connected) {
                        char et[32];
                        snprintf(et, sizeof(et), "tomada%d/estado", i+1);
                        esp_mqtt_client_publish(mqtt_client, et, state?"on":"off", 0, 1, 1);
                    }
                    esp_zb_device_registry();
                }
            }
            return ESP_OK;
        }

        ESP_LOGI(TAG, "📋 Report de dispositivo desconhecido: 0x%04x", src_addr);
    }

    return ESP_OK;
}

void esp_zb_app_signal_handler(esp_zb_app_signal_t *signal_struct)
{
    esp_zb_app_signal_type_t sig = *(esp_zb_app_signal_type_t *)signal_struct->p_app_signal;
    esp_err_t err = signal_struct->esp_err_status;
    switch (sig) {
    case ESP_ZB_ZDO_SIGNAL_SKIP_STARTUP:
        esp_zb_bdb_start_top_level_commissioning(ESP_ZB_BDB_MODE_INITIALIZATION); break;
    case ESP_ZB_BDB_SIGNAL_DEVICE_FIRST_START:
    case ESP_ZB_BDB_SIGNAL_DEVICE_REBOOT:{
        if (err == ESP_OK) esp_zb_bdb_start_top_level_commissioning(ESP_ZB_BDB_MODE_NETWORK_FORMATION); 
        break;
    }    
    case ESP_ZB_BDB_SIGNAL_FORMATION:
        if (err == ESP_OK) {
            ESP_LOGI(TAG, "✅ Rede Zigbee formada (Canal %d)", ZIGBEE_CHANNEL);
            esp_zb_bdb_start_top_level_commissioning(ESP_ZB_BDB_MODE_NETWORK_STEERING);
        } break;
    case ESP_ZB_BDB_SIGNAL_STEERING:
        if (err == ESP_OK) { ESP_LOGI(TAG, "✅ Zigbee pronto!"); zigbee_network_ready = true; } break;
    case ESP_ZB_ZDO_SIGNAL_DEVICE_ANNCE: {
        esp_zb_zdo_signal_device_annce_params_t *dev =
            (esp_zb_zdo_signal_device_annce_params_t *)esp_zb_app_signal_get_params(signal_struct->p_app_signal);
        ESP_LOGI(TAG, "🆕 Dispositivo: 0x%04x", dev->device_short_addr);

        bool existe = false;
        /* Reconexão mesa */
        for (int m = 0; m < MAX_MESAS && !existe; m++)
            for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                if (ieee_equal(lampadas_mesas[m][l].ieee_addr, dev->ieee_addr)) {
                    lampadas_mesas[m][l].short_addr = dev->device_short_addr;
                    lampadas_mesas[m][l].status_lido = false;
                    lampadas_mesas[m][l].online = true;
                    lampadas_mesas[m][l].probe_pending = false;
                    existe = true; salvar_lamps_em_nvs();
                    ESP_LOGI(TAG, "✅ %s reconectada", lampadas_mesas[m][l].name);
                    /* Reaplica reporting — lâmpada pode ter perdido a config ao reiniciar */
                    vTaskDelay(pdMS_TO_TICKS(1000));
                    esp_zb_bind_onoff_reporting(lampadas_mesas[m][l].short_addr,
                                                lampadas_mesas[m][l].endpoint);
                    vTaskDelay(pdMS_TO_TICKS(500));
                    esp_zb_configure_onoff_reporting(lampadas_mesas[m][l].short_addr,
                                                     lampadas_mesas[m][l].endpoint);
                    break;
                }

        /* Reconexão tomada */
        if (!existe) {
            for (int i = 0; i < MAX_TOMADAS; i++)
                if (ieee_equal(tomadas[i].ieee_addr, dev->ieee_addr)) {
                    tomadas[i].short_addr = dev->device_short_addr;
                    tomadas[i].status_lido = false;
                    existe = true; salvar_lamps_em_nvs();
                    ESP_LOGI(TAG, "✅ %s reconectada", tomadas[i].name);
                    break;
                }
        }

        /* Novo — preenche Tomada primeiro, depois Mesa1_L1, Mesa1_L2, Mesa2_L1, Mesa2_L2 */
        if (!existe) {
            bool adicionado = false;
            
            /* Tenta como tomada primeiro */
            for (int i = 0; i < MAX_TOMADAS && !adicionado; i++) {
                if (tomadas[i].short_addr == 0) {
                    tomadas[i].short_addr = dev->device_short_addr;
                    tomadas[i].endpoint = 1;
                    tomadas[i].is_on = false;
                    tomadas[i].status_lido = false;
                    snprintf(tomadas[i].name, sizeof(tomadas[i].name), "Tomada_%d", i+1);
                    memcpy(tomadas[i].ieee_addr, dev->ieee_addr, 8);
                    tomada_count++;
                    salvar_lamps_em_nvs();
                    ESP_LOGI(TAG, "🔌 %s adicionada", tomadas[i].name);
                    esp_zb_read_attr(tomadas[i].short_addr, 1,
                        ESP_ZB_ZCL_CLUSTER_ID_ON_OFF, ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);
                    adicionado = true;
                }
            }
            
            /* Se tomadas cheias, tenta como lâmpada de mesa */
            if (!adicionado) {
                for (int m = 0; m < MAX_MESAS && !adicionado; m++)
                    for (int l = 0; l < LAMPADAS_POR_MESA; l++)
                        if (lampadas_mesas[m][l].short_addr == 0) {
                            lampadas_mesas[m][l].short_addr = dev->device_short_addr;
                            lampadas_mesas[m][l].endpoint = 1;
                            lampadas_mesas[m][l].is_on = true;
                            lampadas_mesas[m][l].status_lido = false;
                            lampadas_mesas[m][l].current_level = BRILHO_INICIAL;
                            lampadas_mesas[m][l].tentativas_max_brilho = 0;
                            snprintf(lampadas_mesas[m][l].name, sizeof(lampadas_mesas[m][l].name), "Mesa%d_L%d", m+1, l+1);
                            memcpy(lampadas_mesas[m][l].ieee_addr, dev->ieee_addr, 8);
                            mesa_lamp_count[m]++;
                            salvar_lamps_em_nvs();
                            ESP_LOGI(TAG, "✅ %s adicionada", lampadas_mesas[m][l].name);
                            esp_zb_read_attr(lampadas_mesas[m][l].short_addr, 1,
                                ESP_ZB_ZCL_CLUSTER_ID_ON_OFF, ESP_ZB_ZCL_ATTR_ON_OFF_ON_OFF_ID);

                            /* Configura reporting ON/OFF para receber estado proativamente */
                            vTaskDelay(pdMS_TO_TICKS(1000));
                            esp_zb_bind_onoff_reporting(lampadas_mesas[m][l].short_addr, 1);
                            vTaskDelay(pdMS_TO_TICKS(500));
                            esp_zb_configure_onoff_reporting(lampadas_mesas[m][l].short_addr, 1);
                            
                            /* Aplica cor do modo atual à lâmpada recém-pareada.
                             * Usa zb_send() para deferir à task_zigbee — evita
                             * chamar WiFi stop/start do contexto Zigbee task.    */
                            vTaskDelay(pdMS_TO_TICKS(500));
                            if (mesa_modo[m] == MODO_PERSONALIZADO) {
                                uint8_t r = mesa_R[m], g = mesa_G[m], b = mesa_B[m];
                                if (r >= 235 && g >= 235 && b >= 235) {
                                    uint16_t ct_branco = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
                                    ESP_LOGI(TAG, "🎨 %s: branco → CT circadiano %d mireds (~%dK)",
                                        lampadas_mesas[m][l].name, ct_branco,
                                        (int)(1000000.0f / ct_branco + 0.5f));
                                    zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=m, .mireds=ct_branco });
                                    mesa_cct_aplicada[m] = ct_branco;
                                } else {
                                    uint16_t cx, cy;
                                    rgb_to_xy(r, g, b, &cx, &cy);
                                    ESP_LOGI(TAG, "🎨 %s: RGB (%d,%d,%d)", lampadas_mesas[m][l].name, r, g, b);
                                    zb_send((zb_cmd_t){ .type=CMD_COLOR_XY, .mesa=m, .x=cx, .y=cy });
                                }
                            } else {
                                uint16_t ct;
                                ct = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
                                ESP_LOGI(TAG, "🌡️ %s: CT circadiano %d mireds (~%dK)",
                                    lampadas_mesas[m][l].name, ct,
                                    (int)(1000000.0f / ct + 0.5f));
                                zb_send((zb_cmd_t){ .type=CMD_COLOR_TEMP, .mesa=m, .mireds=ct });
                                mesa_cct_aplicada[m] = ct;
                            }
                            
                            adicionado = true;
                            break;
                        }
            }
        }
        esp_zb_device_registry();
        break;
    }
    default: break;
    }
}

static esp_zb_cluster_list_t *custom_coordinator_clusters_create(esp_zb_on_off_cluster_cfg_t *on_off_cfg)
{
    esp_zb_cluster_list_t *cl = esp_zb_zcl_cluster_list_create();
    esp_zb_attribute_list_t *bc = esp_zb_basic_cluster_create(NULL);
    esp_zb_basic_cluster_add_attr(bc, ESP_ZB_ZCL_ATTR_BASIC_MANUFACTURER_NAME_ID, (void*)"Espressif");
    esp_zb_basic_cluster_add_attr(bc, ESP_ZB_ZCL_ATTR_BASIC_MODEL_IDENTIFIER_ID, (void*)"ESP32C6.Coord.18W");
    esp_zb_cluster_list_add_basic_cluster(cl, bc, ESP_ZB_ZCL_CLUSTER_SERVER_ROLE);
    esp_zb_cluster_list_add_identify_cluster(cl, esp_zb_identify_cluster_create(NULL), ESP_ZB_ZCL_CLUSTER_SERVER_ROLE);
    esp_zb_cluster_list_add_on_off_cluster(cl, esp_zb_on_off_cluster_create(on_off_cfg), ESP_ZB_ZCL_CLUSTER_CLIENT_ROLE);
    esp_zb_cluster_list_add_level_cluster(cl, esp_zb_level_cluster_create(NULL), ESP_ZB_ZCL_CLUSTER_CLIENT_ROLE);
    esp_zb_cluster_list_add_color_control_cluster(cl, esp_zb_color_control_cluster_create(NULL), ESP_ZB_ZCL_CLUSTER_CLIENT_ROLE);
    return cl;
}

static esp_zb_ep_list_t *custom_coordinator_ep_create(uint8_t eid, esp_zb_on_off_cluster_cfg_t *cfg)
{
    esp_zb_ep_list_t *ep = esp_zb_ep_list_create();
    ESP_ERROR_CHECK(esp_zb_ep_list_add_ep(ep, custom_coordinator_clusters_create(cfg), eid,
        ESP_ZB_AF_HA_PROFILE_ID, ESP_ZB_HA_ON_OFF_SWITCH_DEVICE_ID));
    return ep;
}

static void esp_zb_task(void *pvParameters)
{
    ESP_LOGI(TAG, "╔═══════════════════════════════════════╗");
    ESP_LOGI(TAG, "║          Coordenador Zigbee           ║");
    ESP_LOGI(TAG, "╚═══════════════════════════════════════╝");
    esp_zb_cfg_t nwk = ESP_ZB_ZC_CONFIG();
    esp_zb_init(&nwk);
    esp_zb_on_off_cluster_cfg_t oc = { .on_off = ESP_ZB_ZCL_ON_OFF_ON_OFF_DEFAULT_VALUE };
    esp_zb_device_register(custom_coordinator_ep_create(1, &oc));
    esp_zb_core_action_handler_register(zb_action_handler);
    esp_zb_set_primary_network_channel_set(ZIGBEE_CHANNEL_MASK);
    ESP_ERROR_CHECK(esp_zb_start(false));
    while (true) { esp_zb_main_loop_iteration(); vTaskDelay(pdMS_TO_TICKS(10)); }
}

void app_main(void)
{
    ESP_LOGI(TAG, "╔═════════════════════════════╗");
    ESP_LOGI(TAG, "║     SISTEMA - LÂMPADAS      ║");
    ESP_LOGI(TAG, "║  %d mesas × %d lâmpadas     ║", MAX_MESAS, LAMPADAS_POR_MESA);
    ESP_LOGI(TAG, "╚═════════════════════════════╝");
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase()); ret = nvs_flash_init();
    }
    carregar_lamps_de_nvs();

    /* PASSO 3: cria fila Zigbee + task dedicada (prints) */
    zb_queue = xQueueCreate(10, sizeof(zb_cmd_t));
    if (zb_queue == NULL) {
        ESP_LOGE(TAG, "❌ Falha ao criar zb_queue!");
    }
    wifi_radio_sem = xSemaphoreCreateMutex();
    if (wifi_radio_sem == NULL) {
        ESP_LOGE(TAG, "❌ Falha ao criar wifi_radio_sem!");
    }
    xTaskCreate(task_zigbee, "zigbee_task", 4096, NULL, 5, NULL);

    /* ── DS3231: inicializa I2C e lê horário inicial ───────────────────── */
    rtc_i2c_init();
#ifdef RTC_SET_TIME
    rtc_set_time_now();
#endif
    if (rtc_read_time(&rtc_current)) {
        rtc_ok = true;
        ESP_LOGI(TAG, "🕐 RTC: %02d:%02d:%02d  %02d/%02d/20%02d",
            rtc_current.hour, rtc_current.min, rtc_current.sec,
            rtc_current.day,  rtc_current.month, rtc_current.year);
        uint16_t cct_boot = calcular_cct_circadiano_mireds(rtc_current.hour, rtc_current.min);
        ESP_LOGI(TAG, "🌡️ CCT inicial: %d mireds (~%dK)",
            cct_boot, (int)(1000000.0f / cct_boot + 0.5f));
    } else {
        rtc_ok = false;
        ESP_LOGW(TAG, "⚠️ DS3231 não detectado — CCT circadiana desabilitada (CT fixo)");
    }
    esp_zb_platform_config_t pc = { .radio_config = ESP_ZB_DEFAULT_RADIO_CONFIG(), .host_config = ESP_ZB_DEFAULT_HOST_CONFIG() };
    esp_zb_platform_config(&pc);
    xTaskCreate(esp_zb_task, "Zigbee_main", 12288, NULL, 5, NULL);
    ESP_LOGI(TAG, "⏳ Aguardando 40s para Zigbee...");
    vTaskDelay(pdMS_TO_TICKS(40000));
    ESP_LOGI(TAG, "✅ Zigbee OK! Ligando WiFi...");
    wifi_init_sta();
    vTaskDelay(pdMS_TO_TICKS(15000));
    xTaskCreate(task_controle_automatico, "controle_auto", 8192, NULL, 4, NULL);
    ESP_LOGI(TAG, "✅ Sistema iniciado!");
}