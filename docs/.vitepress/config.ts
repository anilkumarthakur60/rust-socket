import { defineConfig } from 'vitepress'

export default defineConfig({
  base: process.env.GITHUB_ACTIONS === 'true' ? '/rust-socket/' : '/',
  title: 'rust-socket',
  description: 'High-performance Pusher-protocol WebSocket server in Rust, with built-in Pulse-style telemetry and Debug Console',

  head: [
    ['meta', { name: 'theme-color', content: '#f97316' }],
    ['meta', { name: 'og:type', content: 'website' }],
    ['meta', {
      name: 'og:description',
      content: 'Drop-in Pusher-compatible WebSocket server in Rust. Built-in dashboard with live telemetry, browser-based Debug Console, hot-reload of apps, and a 4.9 MB single binary.',
    }],
  ],

  themeConfig: {
    logo: '🔌',
    siteTitle: 'rust-socket',

    nav: [
      { text: 'Guide',     link: '/guide/introduction' },
      { text: 'API',       link: '/api/rest-api' },
      { text: 'Advanced',  link: '/advanced/webhooks' },
      { text: 'Clients',   link: '/clients/javascript' },
      {
        text: 'v0.5.0',
        items: [
          { text: 'Changelog', link: '/guide/changelog' },
          { text: 'GitHub',    link: 'https://github.com/anilkumarthakur60/rust-socket' },
        ],
      },
    ],

    sidebar: {
      '/guide/': [
        {
          text: 'Getting started',
          items: [
            { text: 'Introduction', link: '/guide/introduction' },
            { text: 'Compared with Soketi and Reverb', link: '/guide/comparison' },
            { text: 'Quick start',  link: '/guide/quick-start' },
            { text: 'Configuration', link: '/guide/configuration' },
            { text: 'Connect your app', link: '/guide/connect-your-app' },
          ],
        },
        {
          text: 'Operations',
          items: [
            { text: 'Dashboard tour', link: '/guide/dashboard' },
            { text: 'Debug Console',  link: '/guide/debug-console' },
            { text: 'Production checklist', link: '/guide/operations' },
            { text: 'Deployment',     link: '/guide/deployment' },
          ],
        },
        {
          text: 'Reference',
          items: [
            { text: 'Changelog', link: '/guide/changelog' },
          ],
        },
      ],
      '/api/': [
        {
          text: 'API reference',
          items: [
            { text: 'REST API',           link: '/api/rest-api' },
            { text: 'WebSocket protocol', link: '/api/websocket-protocol' },
            { text: 'Authentication',     link: '/api/authentication' },
            { text: 'Channels',           link: '/api/channels' },
          ],
        },
      ],
      '/advanced/': [
        {
          text: 'Advanced',
          items: [
            { text: 'Webhooks',                   link: '/advanced/webhooks' },
            { text: 'Observability',              link: '/advanced/observability' },
            { text: 'Rate limiting',              link: '/advanced/rate-limiting' },
          ],
        },
      ],
      '/clients/': [
        {
          text: 'Client integration',
          items: [
            { text: 'JavaScript / browser',   link: '/clients/javascript' },
            { text: 'Laravel / PHP',          link: '/clients/laravel' },
            { text: 'Server-side publishing', link: '/clients/server-side' },
          ],
        },
      ],
    },

    socialLinks: [
      { icon: 'github', link: 'https://github.com/anilkumarthakur60/rust-socket' },
    ],

    footer: {
      message: 'Released under the Apache-2.0 OR MIT license.',
      copyright: 'Copyright © 2026 rust-socket contributors',
    },

    search: {
      provider: 'local',
    },

    editLink: {
      pattern: 'https://github.com/anilkumarthakur60/rust-socket/edit/main/docs/:path',
      text: 'Edit this page on GitHub',
    },
  },
})
