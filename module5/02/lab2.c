#include <linux/module.h>
#include <linux/kernel.h>
#include <linux/proc_fs.h>
#include <linux/sched.h>
#include <linux/uaccess.h>
#include <linux/slab.h>

#define PROC_NAME        "proc"  // Имя файла в /proc - используется и при создании, и при удалении
#define MSG_BUF_SIZE     256     // Размер буфера
#define PROC_PERMISSIONS 0666    // Права: чтение+запись для всех

// делаем переменные модуля static
static int len; 
static char *msg;

/* Функция чтения файла /proc/proc */ 
static ssize_t read_proc(struct file *filp, char __user *buf, size_t count, loff_t *offp){
    size_t remaining;

    /* Позиция чтения хранится в *offp, вместо глобального счётчика temp */
    if (*offp >= len)
        return 0;                                    

    remaining = len - *offp;  // Сколько байт реально осталось
    if (count > remaining)
        count = remaining;    // Не читаем больше, чем есть

    /* Копируем с учётом смещения *offp */
    if (copy_to_user(buf, msg + *offp, count))
        return -EFAULT;      // Ошибка копирования в userspace

    *offp += count;    // Сдвигаем позицию
    return count;  // Возвращаем реально прочитанное
}
                                 
static ssize_t write_proc(struct file *filp, const char __user *buf, size_t count, loff_t *offp) {
    /* Защита от переполнения буфера: нельзя записать больше MSG_BUF_SIZE */
    if (count > MSG_BUF_SIZE)
        count = MSG_BUF_SIZE;

    if (copy_from_user(msg, buf, count))
        return -EFAULT;

    len = count;    // Запоминаем новую длину
    *offp = 0;  // Сбрасываем позицию для последующего чтения
    return count;
}

// Структура с указателями на функции-обработчики операций над файлом 
static const struct proc_ops proc_fops = {
    .proc_read  = read_proc, 
    .proc_write = write_proc, 
};

// Функция создания записи в /proc
static int __init create_new_proc_entry(void){
    /* Сначала выделяем буфер, потом создаём запись */
    msg = kmalloc(MSG_BUF_SIZE, GFP_KERNEL);
    if (!msg)
        return -ENOMEM;        // нет памяти - выходим

    /* Создаём /proc/proc; режим PROC_PERMISSIONS, parent = NULL (корень /proc),
     * fops - наши обработчики read/write. */
    if (!proc_create(PROC_NAME, PROC_PERMISSIONS, NULL, &proc_fops)) {
        kfree(msg);   // если запись не создана, память не нужна
        msg = NULL;
        return -ENOMEM; 
    }
    return 0;                         
}

static int __init proc_init(void)
{
    int ret = create_new_proc_entry();
    if (ret) return ret;  
    pr_info("proc_example: loaded\n");
    return 0;
}

// Функция выгрузки модуля - вызывается при rmmod 
static void __exit proc_cleanup(void) {
    remove_proc_entry(PROC_NAME, NULL);
    kfree(msg);
    pr_info("proc_example: unloaded\n");
}
 
MODULE_LICENSE("GPL");
MODULE_AUTHOR("Fantomas");
MODULE_DESCRIPTION("Procfs example module for lab2");
module_init(proc_init);
module_exit(proc_cleanup);
