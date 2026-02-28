# Getting Started - Quick Setup Guide

Welcome! This guide will help you get your portfolio website up and running in just 5 minutes.

## 📋 Before You Start

Have these ready:
- Node.js 18+ installed ([download here](https://nodejs.org/))
- Your profile photo (JPG/PNG)
- Text editor (VS Code recommended)
- Command line/Terminal ready

## ⚡ Quick Start (5 Minutes)

### Step 1: Install Dependencies (1 min)
```bash
npm install
# this includes Lenis for smooth scroll and react-icons for UI accents
```

### Step 2: Start Development Server (1 min)
```bash
npm run dev
```

**Output:**
```
▲ Next.js 14.0.0
- Local: http://localhost:3000

✓ Ready in 1.5s
```

Open `http://localhost:3000` in your browser. You should see the portfolio!

### Step 3: Make Your First Edit (3 min)

Open `app/components/sections/HeroSection.tsx` and edit:

```typescript
// Change this:
<motion.h1>I'm Karthik HV.</motion.h1>

// To this:
<motion.h1>I'm Your Name.</motion.h1>
```

**Save the file** - Your browser will automatically refresh! 🎉

---

## 🎨 Customize in 15 Minutes

### 1. Update Hero Section (3 min)
**File**: `app/components/sections/HeroSection.tsx`

```typescript
// Line ~30: Update greeting
<motion.p>Hi,</motion.p>

// Line ~35: Update name
<motion.h1>I'm Your Name.</motion.h1>

// Line ~40: Update title
<motion.p>Your Professional Title.</motion.p>

// Line ~45-48: Update description
<p className="text-light-muted text-base md:text-lg leading-relaxed max-w-2xl">
  Your intro text. What you do.
</p>
<p className="text-light-muted text-base md:text-lg leading-relaxed max-w-2xl">
  More about yourself.
</p>

// Line ~51-56: Update CTA buttons
<Button label="Your CTA 1" href="#projects" variant="primary" size="lg" />
<Button label="Your CTA 2" href="mailto:your@email.com" variant="secondary" size="lg" />
```

### 2. Update Contact Info (3 min)
**File**: `app/components/sections/ContactSection.tsx`

```typescript
// Line ~50-60: Update email
<a href="mailto:your@email.com">
  your@email.com
</a>

// Line ~60-70: Update phone
<a href="tel:+1234567890">
  +1 234 567 890
</a>

// Line ~75-95: Update social links
<a href="https://github.com/yourname">GitHub →</a>
<a href="https://linkedin.com/in/yourname">LinkedIn →</a>
<a href="https://yourwebsite.com">Website →</a>
```

### 3. Update About Section (3 min)
**File**: `app/components/sections/AboutSection.tsx`

```typescript
// Line ~55-63: Update bio
<p className="text-light-muted leading-relaxed text-base md:text-lg">
  Hello! My name is... [Update your bio]
</p>

// Line ~65-95: Update tech skills
const webDev = [
  'Your Skill 1',
  'Your Skill 2',
  // Add/remove as needed
];

const dataScience = [
  'Your Data Skill 1',
  'Your Data Skill 2',
  // Add/remove as needed
];
```

### 4. Update Previous Projects (3 min)
**File**: `app/components/sections/FeaturedProjectsSection.tsx`

```typescript
// Line ~20: Edit projects array
const projects = [
  {
    title: 'Your Project 1',
    description: 'What you built and why',
    tags: ['React', 'Node.js', 'MongoDB'],
    linkLabel: 'View Project',
    linkHref: 'https://your-project.com',
    isExternal: true,
  },
  // Add more projects...
];
```

### 5. Update Website Metadata (3 min)
**File**: `app/layout.tsx`

```typescript
// Line ~6-20: Rename your site
export const metadata: Metadata = {
  title: 'Your Name | Your Title',
  description: 'A brief description of who you are...',
  keywords: [
    'Your Keywords',
    'Skills You Have',
  ],
|
  // Update more as needed
```

---

## 🖼️ Add Your Profile Photo

1. **Find/create** a professional photo (JPG or PNG, 300x300px minimum)
2. **Rename** it to `profile.jpg`
3. **Place** in the `public/` folder
4. **Add to Hero** in `app/components/sections/HeroSection.tsx`:

```typescript
import Image from 'next/image';

// Add this in HeroSection, after description:
<motion.div className="mt-12 mb-12" variants={itemVariants}>
  <Image 
    src="/profile.jpg" 
    alt="Your Name"
    width={300}
    height={300}
    className="rounded-lg border border-dark-border"
  />
</motion.div>
```

---

## 🎨 Customize Colors (2 min)

**File**: `tailwind.config.ts`

```typescript
// Change this section:
colors: {
  dark: {
    bg: '#0a0a0a',        // Background color
    surface: '#1a1a1a',   // Card backgrounds
    border: '#2a2a2a',    // Border color
  },
  light: {
    text: '#eaeaea',      // Main text
    muted: '#a0a0a0',     // Secondary text
  }
}
```

Common color options:
- **Dark backgrounds**: `#0a0a0a`, `#111111`, `#1a1a1a`
- **Light text**: `#eaeaea`, `#ffffff`, `#f5f5f5`
- **Accents**: `#6366f1` (indigo), `#ec4899` (pink), `#f59e0b` (amber)

---

## 🚀 Deploy in 5 Minutes

### Option 1: Vercel (Easiest) ⭐

1. **Create account** at [vercel.com](https://vercel.com) (free)
2. **Click "New Project"**
3. **Connect your GitHub repo** (or deploy without Git)
4. **Click "Deploy"**

**Done!** Your site is live at `yourname.vercel.app`

### Option 2: Netlify

1. **Build locally**:
   ```bash
   npm run build
   ```

2. **Go to** [netlify.com](https://netlify.com)
3. **Drag and drop** the `.next` folder

### Option 3: Local Production

```bash
npm run build
npm start
# View at http://localhost:3000
```

---

## 📱 Test on Your Phone

1. Find your computer's IP:
   - **Windows**: Run `ipconfig` in Command Prompt → look for "IPv4 Address"
   - **Mac/Linux**: Run `ifconfig` in Terminal → look for "inet"

2. On phone, visit: `http://YOUR_IP:3000`

3. Check if layout looks good on mobile!

---

## ✅ Checklist Before Going Live

- [ ] Updated all personal information
- [ ] Added profile photo
- [ ] Updated contact email / phone
- [ ] Updated tech skills list
- [ ] Updated projects section
- [ ] Tested on mobile device
- [ ] Built successfully: `npm run build`
- [ ] Deployed to Vercel/Netlify
- [ ] Shared with friends! 🎉

---

## 🐛 Troubleshooting

### Port 3000 Already in Use?
```bash
# Windows
netstat -ano | findstr :3000
taskkill /PID <number> /F

# Mac/Linux
lsof -ti:3000 | xargs kill -9
```

### Changes Not Showing?
1. **Hard refresh**: Ctrl+Shift+R (Windows) or Cmd+Shift+R (Mac)
2. **Restart server**: Ctrl+C then `npm run dev`
3. **Clear cache**: Delete `.next` folder

### Build Fails?
```bash
# Clear everything and reinstall
rm -rf node_modules .next
npm install
npm run build
```

### Styling looks broken?
1. Restart dev server
2. Delete `.next` folder
3. Run `npm run dev` again

---

## 📚 Learn More

- **Components Guide**: See `COMPONENTS.md` for all component details
- **Deployment Guide**: See `DEPLOYMENT.md` for detailed setup
- **Project Structure**: See `PROJECT_STRUCTURE.md` for file organization
- **Full README**: See `README.md` for complete documentation

---

## 🎯 Next Steps

1. ✅ Run `npm run dev` (you are here!)
2. 🎨 Customize sections
3. 🖼️ Add your photo
4. 📝 Update content
5. 🚀 Deploy to Vercel
6. 🎉 Share with everyone!

---

## 💡 Pro Tips

1. **Hot Reload**: Edit files and watch changes instantly
2. **Mobile Test**: Open DevTools (F12) → Toggle Device Toolbar
3. **Git Workflow**: Commit changes regularly
4. **Vercel Deploy**: Auto-deploys on every Git push
5. **Custom Domain**: Add your domain in Vercel settings

---

## ❓ Questions?

Check these resources:
- **Next.js**: https://nextjs.org/docs
- **Tailwind**: https://tailwindcss.com/docs
- **Framer Motion**: https://www.framer.com/motion/

---

**You got this! 🚀 Your portfolio is ready to impress!**

*Questions? Issues? Every step is documented in the other guides.*
