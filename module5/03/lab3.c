#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/init.h>
#include <linux/tty.h>
#include <linux/kd.h>
#include <linux/vt.h>
#include <linux/console_struct.h>
#include <linux/vt_kern.h>
#include <linux/timer.h>
#include <linux/kobject.h>
#include <linux/sysfs.h>
#include <linux/string.h>

#define BLINK_DELAY   (HZ / 5)   // период мигания - 200 мс 
#define RESTORE_LEDS  0xFF       //вернуть LEDs в штатный режим 
#define LED_MASK_MAX  0x07       // максимальная битовая маска (три LED) 

// Все переменные модуля static 
static struct timer_list  my_timer;
static struct tty_driver *my_driver;
static struct kobject    *kbleds_kobj;

static int  blink_mask;   /* 0 - не мигаем, >0 - мигаем этой маской */
static bool led_on;       /* текущая фаза мигания: вкл/выкл */

// обёртка вокруг ioctl
static void kbleds_set_leds(int value)
{
    struct tty_struct *tty;

    if (!my_driver || !my_driver->ops || !my_driver->ops->ioctl)
        return;
    if (!vc_cons[fg_console].d)
        return;

    tty = vc_cons[fg_console].d->port.tty;
    if (!tty)
        return;

    my_driver->ops->ioctl(tty, KDSETLED, value);
}

// переключение LEDs между маской и «всё выключено» 
static void my_timer_func(struct timer_list *t)
{
    if (!blink_mask) {
        kbleds_set_leds(RESTORE_LEDS);
        return;             
    }

    led_on = !led_on;
    kbleds_set_leds(led_on ? blink_mask : 0);

    mod_timer(&my_timer, jiffies + BLINK_DELAY);
}


/* --- sysfs: callbacks show / store для атрибута mask --- */
static ssize_t mask_show(struct kobject *kobj, 
    struct kobj_attribute *attr, char *buf) {
    return sysfs_emit(buf, "%d\n", blink_mask);
}

static ssize_t mask_store(struct kobject *kobj, struct kobj_attribute *attr, const char *buf, size_t count)
{
    int val, ret;

    ret = kstrtoint(buf, 10, &val);
    if (ret)
        return ret;
    if (val < 0 || val > LED_MASK_MAX)
        return -EINVAL;

    blink_mask = val; // Записываем новую маску 
    timer_delete_sync(&my_timer); // Останавливаемся и дожидаемся, пока текущий колбэк доработает

    if (val == 0) { // вернуть LEDs в норму
        kbleds_set_leds(RESTORE_LEDS);
    } else { // включить нужную маску и запустить таймер мигания
        led_on = true;
        kbleds_set_leds(blink_mask);
        mod_timer(&my_timer, jiffies + BLINK_DELAY);
    }

    return count;
}

/* права на файл mask (0644): ядро на этапе компиляции
 * блокирует запись для остальных пользователей */
static struct kobj_attribute mask_attr =__ATTR(mask, 0644, mask_show, mask_store);


/* --- init / exit --- */
static int __init kbleds_init(void) {
    int err;
    // Проверяем, что есть активная консоль и tty драйвер
    pr_info("kbleds: loading\n");
    if (!vc_cons[fg_console].d || !vc_cons[fg_console].d->port.tty) {
        pr_err("kbleds: no active console\n");
        return -ENODEV;
    }

    my_driver = vc_cons[fg_console].d->port.tty->driver;
    if (!my_driver || !my_driver->ops) {
        pr_err("kbleds: no tty driver\n");
        return -ENODEV;
    }
    //  инициализируем таймер и запоминаем колбэк
    timer_setup(&my_timer, my_timer_func, 0);

    kbleds_kobj = kobject_create_and_add("kbleds", kernel_kobj);
    if (!kbleds_kobj)
        return -ENOMEM;

    err = sysfs_create_file(kbleds_kobj, &mask_attr.attr);
    if (err) {
        pr_err("kbleds: failed to create sysfs file\n");
        kobject_put(kbleds_kobj);
        return err;
    }

    pr_info("kbleds: loaded; write bitmask to /sys/kernel/kbleds/mask\n");
    return 0;
}

static void __exit kbleds_exit(void)
{
    pr_info("kbleds: unloading\n");

    /* Сначала убираем sysfs - новые записи уже невозможны, потом гасим таймер. */
    sysfs_remove_file(kbleds_kobj, &mask_attr.attr);
    kobject_put(kbleds_kobj);

    blink_mask = 0;
    timer_delete_sync(&my_timer);
    kbleds_set_leds(RESTORE_LEDS);
}

module_init(kbleds_init);
module_exit(kbleds_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Yekaterina Pavlikova");
MODULE_DESCRIPTION("Blink keyboard LEDs, controlled via sysfs bitmask");