import { onBeforeUnmount, onMounted, ref } from 'vue'

/**
 * 窄屏（<900px）标记：列表页据此在表格与卡片两套渲染之间切换。
 * 用 matchMedia 而不是一次性 window.innerWidth，窗口拉伸时也会跟着变。
 */
export function useNarrow(query = '(max-width: 899px)') {
  const isNarrow = ref(false)
  let mq = null
  const apply = (event) => {
    isNarrow.value = event.matches
  }
  onMounted(() => {
    if (typeof window === 'undefined' || !window.matchMedia) return
    mq = window.matchMedia(query)
    isNarrow.value = mq.matches
    mq.addEventListener('change', apply)
  })
  onBeforeUnmount(() => {
    if (mq) mq.removeEventListener('change', apply)
    mq = null
  })
  return { isNarrow }
}
