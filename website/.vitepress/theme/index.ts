import {useData} from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import {defineComponent, h} from 'vue'
import './style.css'

// The pre-1.0 stamp is rendered once from the theme so it cannot drift per
// page. Surfaces that already carry their own warning — the lobby card's
// corner stamp and the intro's contextual warning block — opt out by source
// path, keeping every other public page stamped.
const STAMPLESS: Record<string, true> = {'index.md': true, 'docs/intro.md': true}

const WipStamp = defineComponent({
  name: 'WipStamp',
  setup() {
    const {page} = useData()
    return () =>
      STAMPLESS[page.value.relativePath]
        ? null
        : h(
            'div',
            {class: 'wip-corner'},
            h('span', {class: 'stamp-wip'}, 'Pre-1.0 \u2014 API may change'),
          )
  },
})

export default {
  extends: DefaultTheme,
  Layout: () =>
    h(DefaultTheme.Layout, null, {
      // Present on every layout (doc, page, 404). The element itself is
      // position: fixed, so it sits in the corner without shifting the page.
      'layout-top': () => h(WipStamp),
    }),
}
