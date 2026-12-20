Написать модуль ядра Hello World для своей версии ядра. Поменять описание модуля, добавить себя как автора и придумать свою лицензию.
Результаты выложить на github или др. общедоступный git. Cсылку на git выслать в ЛС для проверки.
Скрины запуска модуля не забываем.

---

### 1. Установка заголовочных файлов Linux

```bash
apt-get install build-essential linux-headers-$(uname -r)
```

### 2. Исходный код модуля "Hello World"

```c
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
```

### 3. Создайте Makefile для компиляции модуля ядра.

```Makefile
obj-m += hello.o

all:
	make -C /lib/modules/$(shell uname -r)/build M=$(CURDIR) modules

clean:
	make -C /lib/modules/$(shell uname -r)/build M=$(CURDIR) clean
```


```bash
# make

make -C /lib/modules/7.0.0-28-generic/build M=/home/vkostovsky/Документы/Eltex_Autumn/module5/01 modules
make[1]: вход в каталог «/usr/src/linux-headers-7.0.0-28-generic»
make[2]: вход в каталог «/home/vkostovsky/Документы/Eltex_Autumn/module5/01»
  CC [M]  hello.o
  MODPOST Module.symvers
  CC [M]  hello.mod.o
  CC [M]  .module-common.o
  LD [M]  hello.ko
  BTF [M] hello.ko
Skipping BTF generation for hello.ko due to unavailability of vmlinux
make[2]: выход из каталога «/home/vkostovsky/Документы/Eltex_Autumn/module5/01»
make[1]: выход из каталога «/usr/src/linux-headers-7.0.0-28-generic»
```

### 4. Вставьте или удалите модуль примера ядра.

```bash
$ sudo insmod hello.ko

$ sudo dmesg | tail -1
[ 1865.003064] Hello world!

$ sudo rmmod hello.ko

$ sudo dmesg | tail -1
[ 2062.194624] Очистка модуля.
```

![Скриншот](Pasted%20image%2020261221000948.png)
![Скриншот](Pasted%20image%2020261221001835.png)
![Скриншот](Pasted%20image%2020261221002131.png)