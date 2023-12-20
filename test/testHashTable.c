#include "../src/DHT_ucx/shared_mem_table/shared_mem_table.h"

#include <setjmp.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>

#include <cmocka.h>

#define LIST_SIZE 20

static void test_linked_list(void **state) {

  struct cont_mem {
    uint32_t value;
    struct bucket_tail tail;
  };

  struct cont_mem *mem =
      (struct cont_mem *)malloc(sizeof(struct cont_mem) * LIST_SIZE);

  struct linked_list_head ll = {.head = NULL, .tail = NULL};

  mem[0].value = 1;

  ll_add_to_front(&ll, &mem[0], offsetof(struct cont_mem, value));

  assert_memory_equal(ll.head, &mem[0], sizeof(void *));
  assert_memory_equal(ll.tail, &mem[0], sizeof(void *));

  assert_null(mem[0].tail.prev);
  assert_null(mem[0].tail.next);

  // void *front_data = ll_entry(&ll, 0, void *);
  // EXPECT_EQ(front_data, data);

  // TEST(LinkedListTest, MoveToFront) {
  //   struct linked_list_head ll;
  //   ll_init(&ll);

  //   void *data = (void *)0x1234;
  //   ll_add_to_front(&ll, data, 4);

  //   ll_mv_to_front(&ll, data, 4);

  //   void *front_data = ll_entry(&ll, 0, void *);
  //   EXPECT_EQ(front_data, data);
  // }

  // TEST(LinkedListTest, PopBackToFront) {
  //   struct linked_list_head ll;
  //   ll_init(&ll);

  //   void *data = (void *)0x1234;
  //   ll_add_to_front(&ll, data, 4);

  //   void *popped_data = ll_pop_back_to_front(&ll, 4);
  //   EXPECT_EQ(popped_data, data);
  // }

  free(mem);
}
int main(void) {
  const struct CMUnitTest tests[] = {cmocka_unit_test(test_linked_list)};

  return cmocka_run_group_tests(tests, NULL, NULL);
}