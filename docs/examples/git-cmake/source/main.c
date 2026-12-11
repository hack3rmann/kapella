#include <stdio.h>

int main(void) {
    char model[256];
    if (!fgets(model, sizeof(model), stdin))
        return 1;
    printf("v1 %s", model);
    return 0;
}
