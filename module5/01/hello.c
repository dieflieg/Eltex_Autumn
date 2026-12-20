#include <linux/module.h> // включено для всех модулей ядра
#include <linux/kernel.h> // включено для KERN_INFO
#include <linux/init.h> // включено для макросов __init и __exit

MODULE_LICENSE("FROG");
MODULE_AUTHOR("Павликова Екатерина");
MODULE_DESCRIPTION("Простой модуль Hello World");

static int __init hello_init(void)
{
    printk(KERN_INFO "Hello world!\n");
    return 0; // Ненулевой возвращаемый результат означает, что модуль не удалось загрузить.
}

static void __exit hello_cleanup(void)
{
    printk(KERN_INFO "Очистка модуля.\n");
}

module_init(hello_init);
module_exit(hello_cleanup);