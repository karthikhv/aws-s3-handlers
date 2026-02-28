# Component Documentation

Comprehensive guide to all reusable components in the portfolio.

## UI Components

### Button Component
**File**: `app/components/ui/Button.tsx`

**Purpose**: Minimal button component with hover and focus states

**Props**:
```typescript
interface ButtonProps {
  label: string;              // Button text
  href?: string;              // URL for link button
  onClick?: () => void;       // Click handler for button
  variant?: 'primary' | 'secondary'; // Style variant
  size?: 'sm' | 'md' | 'lg';  // Button size
  isExternal?: boolean;       // Open in new tab
}
```

**Usage**:
```typescript
// Link Button
<Button 
  label="View Projects"
  href="#projects"
  variant="primary"
  size="lg"
/>

// Internal Button
<Button 
  label="Learn More"
  href="/about"
  variant="secondary"
/>

// External Link
<Button 
  label="GitHub"
  href="https://github.com/karthikhv"
  isExternal={true}
/>

// Action Button
<Button 
  label="Download CV"
  onClick={() => downloadFile()}
  variant="secondary"
/>
```

**Variants**:
- `primary`: Border with text, filled on hover
- `secondary`: Subtle border, text only

**Sizes**:
- `sm`: 12px text, small padding
- `md`: 16px text, medium padding (default)
- `lg`: 18px text, large padding

---

### Tag Component
**File**: `app/components/ui/Tag.tsx`

**Purpose**: Technology/skill labels

**Props**:
```typescript
interface TagProps {
  label: string;
  variant?: 'primary' | 'secondary';
}
```

**Usage**:
```typescript
<Tag label="React.js" variant="primary" />
<Tag label="TypeScript" variant="secondary" />
```

**Variants**:
- `primary`: Filled background
- `secondary`: Border only

---

### ProjectCard Component
**File**: `app/components/ui/ProjectCard.tsx`

**Purpose**: Feature project display with alternating layout

**Props**:
```typescript
interface ProjectCardProps {
  title: string;
  description: string;
  tags: string[];
  index: number;
  linkLabel?: string;
  linkHref?: string;
  isExternal?: boolean;
}
```

**Features**:
- Even indexes: content left, image right
- Odd indexes: image left, content right
- Smooth scroll animations
- Hover effects on images

**Usage**:
```typescript
<ProjectCard
  title="E-commerce Platform"
  description="Full-stack web application..."
  tags={['React', 'Node.js', 'MongoDB']}
  index={0}
  linkLabel="View Project"
  linkHref="https://example.com"
  isExternal={true}
/>
```

---

### TimelineItem Component
**File**: `app/components/ui/TimelineItem.tsx`

**Purpose**: Vertical timeline elements for experience

**Props**:
```typescript
interface TimelineItemProps {
  date: string;
  title: string;
  company: string;
  description: string[];
  isLast?: boolean;
}
```

**Usage**:
```typescript
<TimelineItem
  date="Jan 2025 – July 2025"
  title="Data Analyst Intern"
  company="Optimize My Data • Remote"
  description={[
    'Managed 50GB daily pipelines',
    'Built Airflow workflows',
    'Reduced costs by 75%'
  ]}
/>
```

---

### SkillGrid Component
**File**: `app/components/ui/SkillGrid.tsx`

**Purpose**: Grid layout for organizing skills

**Props**:
```typescript
interface SkillGridProps {
  columns?: 2 | 3;
  children: React.ReactNode;
}
```

**Sub-Component** - SkillCategory:
```typescript
<SkillCategory 
  title="Web Development"
  items={[
    'JavaScript (ES6+)',
    'React.js',
    'Next.js'
  ]}
/>
```

**Usage**:
```typescript
<SkillGrid columns={2}>
  <SkillCategory 
    title="Frontend"
    items={['React', 'TypeScript']}
  />
  <SkillCategory 
    title="Backend"
    items={['Node.js', 'Python']}
  />
</SkillGrid>
```

---

## Section Components

### HeroSection
**File**: `app/components/sections/HeroSection.tsx`

Large bold typography with fade-in animations and CTA buttons.

**Key Features**:
- Staggered animation on load
- Large fluid typography
- Call-to-action buttons
- Scroll indicator

**Customization**:
```typescript
// Update greeting
<motion.p>Hi,</motion.p>

// Update name
<motion.h1>I'm Your Name.</motion.h1>

// Update subtitle
<motion.p>Your professional subtitle.</motion.p>

// Update CTAs
<Button href="#section" label="Your CTA" />
```

---

### AboutSection
**File**: `app/components/sections/AboutSection.tsx`

Bio and tech stack in grid layout.

**Features**:
- Numbered section header (01.)
- Paragraphs with fade-in
- Tech stack in 2-column grid

**To Add/Edit**:
1. Update bio paragraphs
2. Edit `webDev` array
3. Edit `dataScience` array
4. Customize section number as needed

---

### FeaturedProjectsSection (renamed Projects Section)
**File**: `app/components/sections/FeaturedProjectsSection.tsx`

A premium grid of GitHub repositories driven from `/data/projects.ts`.
Cards are 3D-tilt, glass-blur panels with gradient-border glow on hover. Section uses `AnimatedSection` for staggered reveal.

**To Add / Update Projects**:
1. Update `/data/projects.ts` with objects:
```ts
{
  title: string;
  description: string;
  tech: string[];
  githubUrl: string;
}
```
2. No other changes are required; the component maps automatically.

---

### New Utility Components

- **AnimatedSection** (`app/components/AnimatedSection.tsx`): Wraps content in a scroll-triggered fade-up animation with staggered children.
- **MagneticButton** (`app/components/MagneticButton.tsx`): Button that subtly moves toward the cursor when hovered.
- **ParallaxText** (`app/components/ParallaxText.tsx`): Moves text at a different scroll speed to create depth.
- **ProjectCard3D** (`app/components/ProjectCard3D.tsx`): Enhanced project card with 3D tilt, gradient border and glass blur.
- **ScrollProgress** (`app/components/ScrollProgress.tsx`): Slim progress bar at top reflecting scroll position.
- **GradientBackground** (`app/components/GradientBackground.tsx`): Animated mesh background with mouse-follow glow and noise overlay.

---

### DataScienceProjectsSection
**File**: `app/components/sections/DataScienceProjectsSection.tsx`

Grid display of analytics projects.

(Unaffected by the GitHub-driven engineering projects update.)

**To Add Projects**:
Add items to the `projects` array with structure:
```typescript
{
  title: 'Project Name',
  description: 'Brief description',
  tags: ['Tag1', 'Tag2']
}
```

---

### ExperienceSection
**File**: `app/components/sections/ExperienceSection.tsx`

Vertical timeline of professional experience.

**To Add Experience**:
```typescript
const experiences = [
  {
    date: 'Jan 2025 – Present',
    title: 'Job Title',
    company: 'Company Name • Location',
    description: [
      'Achievement 1',
      'Achievement 2',
      'Achievement 3'
    ]
  }
];
```

---

### EducationSection
**File**: `app/components/sections/EducationSection.tsx`

Education and qualifications display.

**To Add Education**:
```typescript
const education = [
  {
    degree: 'M.Sc. Data Science',
    institution: 'University Name',
    period: '2025–2026'
  }
];
```

---

### CertificationsSection
**File**: `app/components/sections/CertificationsSection.tsx`

Credentials in grid layout.

**To Add Certifications**:
Simply add strings to `certifications` array:
```typescript
const certifications = [
  'SAP Data Analyst',
  'Microsoft Power BI',
  'AWS Certified',
];
```

---

### ContactSection
**File**: `app/components/sections/ContactSection.tsx`

Call-to-action with contact information.

**Features**:
- Contact email and phone
- Social links (GitHub, LinkedIn, Website)
- CTA button

**To Customize**:
- Update email address
- Update phone number
- Update social links
- Modify message

---

### Navigation Component
**File**: `app/components/Navigation.tsx`

Fixed navbar with scroll-aware styling.

**Features**:
- Sticky position
- Changes appearance on scroll
- Mobile-responsive
- Links to main sections

**To Customize**:
```typescript
const navItems = [
  { label: 'About', href: '#about' },
  { label: 'Projects', href: '#projects' },
  // Add more sections
];
```

---

### Footer Component
**File**: `app/components/Footer.tsx`

Footer with links and metadata.

**Sections**:
- Brand info
- Quick links
- Social links
- Copyright

---

## Styling & Theme

### Colors
Edit `tailwind.config.ts`:
```typescript
colors: {
  dark: {
    bg: '#0a0a0a',      // Main background
    surface: '#1a1a1a', // Cards, containers
    border: '#2a2a2a',  // Borders
  },
  light: {
    text: '#eaeaea',    // Primary text
    muted: '#a0a0a0',   // Secondary text
  }
}
```

### Typography
Fluid scaling configured with `clamp()`:
- **Headings**: Scale automatically
- **Body text**: 0.95rem → 1.1rem
- **Responsive**: Optimized for all screens

### Spacing
Using Tailwind standard spacing:
- `mb-4`: margin-bottom (1rem)
- `p-8`: padding (2rem)
- `gap-6`: grid gap (1.5rem)

---

## Animations

### Motion Variants
Components use consistent animation patterns:

```typescript
// Container animations
const containerVariants = {
  hidden: { opacity: 0 },
  visible: {
    opacity: 1,
    transition: { staggerChildren: 0.1 }
  }
};

// Item animations
const itemVariants = {
  hidden: { opacity: 0, y: 20 },
  visible: { 
    opacity: 1, 
    y: 0,
    transition: { duration: 0.6 }
  }
};
```

### Scroll Animations
Elements animate when scrolled into view:
```typescript
<motion.div
  initial="hidden"
  whileInView="visible"
  viewport={{ once: true, margin: '-100px' }}
  variants={containerVariants}
>
  {/* Content */}
</motion.div>
```

---

## Best Practices

1. **Always use `'use client'`** at top of client components
2. **Keep components small** and focused
3. **Use TypeScript** for type safety
4. **Add animations** to enhance UX
5. **Make responsive** with Tailwind utilities
6. **Test on mobile** regularly
7. **Follow naming conventions** (PascalCase for components)
8. **Document custom props** with JSDoc comments

---

## Common Customizations

### Change Section Number Style
In each section component:
```typescript
<p className="section-number">01. Section Title</p>
```

### Add Images to Projects
```typescript
import Image from 'next/image';

<Image 
  src="/project-image.jpg"
  alt="Project name"
  width={600}
  height={400}
  className="rounded-lg"
/>
```

### Link External Websites
```typescript
<a href="https://example.com" target="_blank" rel="noopener noreferrer">
  External Link
</a>
```

### Change Animation Speed
In component variants, adjust `duration`:
```typescript
transition: { duration: 0.8 } // Longer duration = slower
```

---

## Testing Components

### Development
```bash
npm run dev
# Visit http://localhost:3000 and check each section
```

### Build Check
```bash
npm run build
# Ensure no errors
```

### Type Check
```bash
npx tsc --noEmit
# Catch TypeScript errors
```

---

## Troubleshooting

**Animations not running?**
- Ensure component uses `'use client'`
- Check Framer Motion is installed
- Verify viewport margin is correct

**Styling not applied?**
- Restart dev server
- Check Tailwind config paths
- Ensure CSS is imported

**Links not working?**
- Use `href` for navigation
- Use `target="_blank"` for external links
- Add `rel="noopener noreferrer"` to external links

---

## Resources

- [Next.js Documentation](https://nextjs.org/docs)
- [Tailwind CSS](https://tailwindcss.com/docs)
- [Framer Motion](https://www.framer.com/motion/)
- [TypeScript Handbook](https://www.typescriptlang.org/docs/)

---

**Happy building! 🚀**
