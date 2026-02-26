# Quick Start & Deployment Guide

## 🚀 Quick Start (Local Development)

### 1. Install Dependencies
```bash
npm install
```

### 2. Start Development Server
```bash
npm run dev
```

Visit `http://localhost:3000`

### 3. Make Changes
Edit files in `/app` and changes will hot-reload automatically.

## 🎯 Customization Guide

### Step 1: Update Hero Section
File: `app/components/sections/HeroSection.tsx`

```typescript
// Update the text content:
<motion.h1>I'm Karthik HV.</motion.h1>
<motion.p>Absolute Learner / Tech Enthusiast.</motion.p>

// Update CTA email:
<Button href="mailto:karthikhv018@gmail.com" />
```

### Step 2: Add Profile Image
1. Place `profile.jpg` in `public/profile.jpg`
2. In Hero Section, add:

```typescript
import Image from 'next/image';

<Image 
  src="/profile.jpg" 
  alt="Karthik HV"
  width={300}
  height={300}
  className="rounded-lg"
/>
```

### Step 3: Update Metadata
File: `app/layout.tsx`

```typescript
export const metadata: Metadata = {
  title: 'Your Name | Your Title',
  description: 'Your description',
  // Update OpenGraph and Twitter cards
};
```

### Step 4: Customize Colors
File: `tailwind.config.ts`

```typescript
colors: {
  dark: {
    bg: '#0a0a0a',      // Change background
    surface: '#1a1a1a',
    border: '#2a2a2a',
  },
  light: {
    text: '#eaeaea',    // Change text
    muted: '#a0a0a0',
  }
}
```

## 📦 Build for Production

### Local Build
```bash
npm run build
npm start
```

This creates an optimized production build in `.next/`

## 🌐 Deployment Options

### Option 1: Vercel (Recommended) ⭐

**Easiest option - zero configuration**

1. Push code to GitHub
2. Go to [vercel.com](https://vercel.com)
3. Click "New Project"
4. Select your GitHub repository
5. Click "Deploy"

That's it! Your site is live.

**Auto-deploys on every push to main branch**

### Option 2: Netlify

1. Build locally: `npm run build`
2. Go to [netlify.com](https://netlify.com)
3. Click "Add new site"
4. Drag and drop the `.next` folder

### Option 3: Docker (Self-hosted)

```dockerfile
# Dockerfile
FROM node:18-alpine

WORKDIR /app
COPY package*.json ./
RUN npm install

COPY . .
RUN npm run build

EXPOSE 3000

CMD ["npm", "start"]
```

## ✅ Pre-deployment Checklist

- [ ] Update `metadata` in `app/layout.tsx`
- [ ] Update all section content with your information
- [ ] Add profile image to `public/`
- [ ] Update contact email in all CTA buttons
- [ ] Test on mobile devices
- [ ] Run `npm run build` - no errors
- [ ] Check Next.js version: `npm list next`
- [ ] Run type check: `npx tsc --noEmit`

## 🔍 Testing

### Lighthouse Audit
1. Build: `npm run build && npm start`
2. Open browser DevTools (F12)
3. Go to "Lighthouse" tab
4. Run audit

**Target scores:**
- Performance: 95+
- Accessibility: 95+
- Best Practices: 95+
- SEO: 100

### Responsive Testing
- Test on mobile (375px)
- Test on tablet (768px)
- Test on desktop (1440px)

Use Chrome DevTools: `F12` → Toggle Device Toolbar

## 🛠️ Troubleshooting

### Port 3000 Already in Use
```bash
# Windows
netstat -ano | findstr :3000
taskkill /PID <PID> /F

# macOS/Linux
lsof -ti:3000 | xargs kill -9
```

### Build Fails
1. Clear cache: `rm -rf .next node_modules`
2. Reinstall: `npm install`
3. Rebuild: `npm run build`

### Animations Not Working
- Check Framer Motion is installed: `npm list framer-motion`
- Ensure components use `'use client'` directive

### Tailwind Styles Not Applied
1. Check `tailwind.config.ts` content paths
2. Restart dev server: `Ctrl+C` then `npm run dev`
3. Clear Tailwind cache: `rm -rf .next`

## 📊 Environment Variables

### For Production
Create `.env.production`:
```
NEXT_PUBLIC_SITE_URL=https://yourdomain.com
```

### For Analytics (Optional)
```
NEXT_PUBLIC_VERCEL_ANALYTICS_ENABLED=true
```

## 🚀 Performance Tips

1. **Image Optimization**
   - Use WebP format for images
   - Compress before uploading
   - Use Next.js Image component

2. **Code Splitting**
   - Already handled by Next.js
   - Dynamic imports for heavy components

3. **Font Loading**
   - Use system fonts (already configured)
   - Or use `next/font` for custom fonts

4. **Caching**
   - Vercel handles caching by default
   - Configure in `vercel.json` if needed

## 📚 Resources

- **Next.js Docs**: https://nextjs.org/docs
- **Tailwind CSS**: https://tailwindcss.com/docs
- **Framer Motion**: https://www.framer.com/motion/
- **Vercel Deploy**: https://vercel.com/docs
- **SEO Guide**: https://nextjs.org/learn/seo

## 🎨 Further Customization

### Change Fonts
File: `app/styles/globals.css`

```css
body {
  font-family: 'Your Font Name', sans-serif;
}
```

Or use Next.js fonts:
```typescript
// In layout.tsx
import { Inter } from 'next/font/google';

const inter = Inter({ subsets: ['latin'] });

// Use: className={inter.className}
```

### Add Dark Mode Toggle
1. Install: `npm install next-themes`
2. Wrap app in ThemeProvider
3. Use `useTheme()` hook

### Custom Domain (Vercel)
1. In Vercel project settings
2. Go to "Domains"
3. Add your custom domain
4. Update DNS records

## 💬 Support

For issues:
1. Check the README.md
2. Search GitHub issues
3. Ask in Next.js Discord
4. Check component documentation

---

**Happy building! 🚀**
