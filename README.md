# Karthik HV - Portfolio Website

A production-ready, minimal personal portfolio website built with modern web technologies.

## 🎨 Design Inspiration

Design follows minimalist brutalism aesthetic inspired by [Nick Velten's portfolio](https://www.nickvelten.nl/) with an added premium animation layer.

**Key Design Features:**
- Minimal black/white theme (#0a0a0a background, #f5f5f5 text)
- Bold, huge typography with cinematic scale
- Clean grid-based layouts
- Generous whitespace and premium white space
- Smooth physics-based scrolling (Lenis)
- Scroll storytelling with motion hierarchy and parallax depth
- Section-based reveals with staggered children
- Mouse-follow glow and noise texture overlay
- Floating navbar with blur backdrop
- Magnetic buttons, 3D tilt project cards, animated underline links
- Animated gradient background and page transition
- Responsive mobile-first design

## 🚀 Tech Stack

**Frontend:**
- **Next.js 14** - React framework with App Router
- **TypeScript** - Type-safe development
- **Tailwind CSS** - Utility-first styling
- **Framer Motion** - Smooth scroll animations and interactions
- **Lenis** - Smooth, physics-based scrolling
- **React Icons** - Lightweight icon set for UI accents

**Development:**
- Modern tooling optimized for both development and production
- SEO-friendly with proper metadata
- Lighthouse optimized
- Semantic HTML
- Accessible components

## 📁 Project Structure

```
/app
  /components
    /sections          # Page sections
    /ui                # Reusable UI components
  /styles              # Global stylesheets
  layout.tsx           # Root layout with metadata
  page.tsx             # Home page

/public                # Static assets (add `noise.png` for background texture)

Package.json           # Dependencies and scripts
tsconfig.json          # TypeScript configuration
tailwind.config.ts     # Tailwind CSS configuration
next.config.js         # Next.js configuration
```

## 🎯 Components

### Reusable UI Components
- **Button** - Minimal buttons with hover states
- **Tag** - Technology/skill labels
- **ProjectCard** - Feature project display with alternating layouts
- **TimelineItem** - Vertical timeline for experience
- **SkillGrid** - Grid layout for organizing skills

### Page Sections
- **HeroSection** - Large typography hero with CTAs
- **AboutSection** - Bio and tech stack
- **FeaturedProjectsSection** (Projects grid) - GitHub-driven engineering & data projects
- **DataScienceProjectsSection** - Analytics projects grid
- **ExperienceSection** - Professional experience timeline
- **EducationSection** - Education and qualifications
- **CertificationsSection** - Credentials display
- **ContactSection** - Call to action with contact info

### Layout Components
- **Navigation** - Fixed navbar with scroll-aware styling
- **Footer** - Link collection with metadata

## 💻 Getting Started

### Prerequisites
- Node.js 18+ and npm/yarn

### Installation

```bash
# Clone or navigate to project directory
cd "2026 new website"

# Install dependencies
npm install

# Start development server
npm run dev
```

Visit `http://localhost:3000` to see your portfolio.

## 📝 Configuration

### Personal Information
Edit the following files to customize content:

- **Hero Section**: [app/components/sections/HeroSection.tsx](app/components/sections/HeroSection.tsx)
- **About Section**: [app/components/sections/AboutSection.tsx](app/components/sections/AboutSection.tsx)
- **Projects**: [app/components/sections/FeaturedProjectsSection.tsx](app/components/sections/FeaturedProjectsSection.tsx) (data/projects.ts drives content)
- **Experience**: [app/components/sections/ExperienceSection.tsx](app/components/sections/ExperienceSection.tsx)
- **Contact Info**: [app/components/sections/ContactSection.tsx](app/components/sections/ContactSection.tsx)

### Styling
- **Colors**: [tailwind.config.ts](tailwind.config.ts) - Custom color palette
- **Global Styles**: [app/styles/globals.css](app/styles/globals.css)
- **Typography**: Configured in Tailwind with fluid scaling

### SEO & Metadata
Edit [app/layout.tsx](app/layout.tsx) to update:
- Title and description
- Open Graph tags
- Twitter card info
- Keywords
- Canonical URLs

## 🎬 Features

### Animations
- **Page Scroll**: Smooth scroll behavior
- **Fade In**: Subtle opacity transitions
- **Slide Up**: Content slides up on view
- **Stagger**: Sequential item animations
- **Hover Effects**: Interactive scale and color changes

### Responsive Design
- Mobile-first approach
- Fluid typography scaling
- Flexible grid layouts
- Touch-friendly interactive elements

### Performance
- Image optimization with Next.js
- Code splitting for faster loads
- Optimized CSS with Tailwind
- Minimal JavaScript footprint
- SEO-friendly structure

## 📦 Build & Deploy

### Build for Production

```bash
npm run build
npm start
```

### Deploy to Vercel (Recommended)

Vercel is the creator of Next.js and provides zero-config deployment:

```bash
# Install Vercel CLI
npm i -g vercel

# Deploy
vercel
```

**One-click Deploy:**
1. Push code to GitHub
2. Connect repository to Vercel
3. Auto-deploys on every push

### Other Deployment Options
- **Netlify** - Static site hosting
- **AWS Amplify** - Managed deployment
- **Docker** - Container deployment

## 🎨 Customization

### Colors
Edit color variables in [tailwind.config.ts](tailwind.config.ts):

```typescript
colors: {
  dark: {
    bg: '#0a0a0a',      // Main background
    surface: '#1a1a1a', // Card surfaces
    border: '#2a2a2a',  // Border lines
  },
  light: {
    text: '#eaeaea',    // Primary text
    muted: '#a0a0a0',   // Secondary text
  }
}
```

### Typography Scale
All typography automatically scales with viewport using `clamp()`:
- **H1**: 2.5rem to 4.5rem
- **H2**: 2rem to 3.5rem
- **H3**: 1.25rem to 1.75rem
- **Body**: 0.95rem to 1.1rem

### Adding New Sections
1. Create component in [app/components/sections/](app/components/sections/)
2. Import in [app/page.tsx](app/page.tsx)
3. Add to page content

## 📊 Performance Metrics

Target Lighthouse Scores:
- **Performance**: 95+
- **Accessibility**: 95+
- **Best Practices**: 95+
- **SEO**: 100

Run audit:
```bash
npm run build
npm start
# Then use Chrome DevTools > Lighthouse
```

## 🔒 Security Headers

Configured in [next.config.js](next.config.js):
- X-Content-Type-Options
- X-Frame-Options
- X-XSS-Protection
- Referrer-Policy
- Permissions-Policy

## 📄 License

This portfolio template is open source. Customize freely for your own use.

## 🤝 Support

For issues or questions:
1. Check Next.js docs: https://nextjs.org/docs
2. Tailwind docs: https://tailwindcss.com/docs
3. Framer Motion: https://www.framer.com/motion/

---

**Built with ❤️ for modern web development**
