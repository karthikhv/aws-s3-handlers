'use client';

import React from 'react';
import { motion } from 'framer-motion';
import MagneticButton from '../MagneticButton';

/**
 * Hero Section - OPTIMIZED for performance
 * Removed: useScroll, useTransform, useState typing animation, ParallaxText wrapper
 * Result: No scroll listeners, no frame-by-frame re-renders, clean simple reveal
 */
const HeroSection: React.FC = () => {
  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: {
        staggerChildren: 0.08,
        delayChildren: 0.1,
      },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.6, ease: 'easeOut' },
    },
  };

  return (
    <section className="relative min-h-screen flex items-center pt-20 md:pt-0 pb-20 px-4 md:px-8">
      <motion.div
        className="flex-1 max-w-3xl"
        initial="hidden"
        animate="visible"
        variants={containerVariants}
      >
        {/* Main Heading */}
        <motion.h1
          className="text-[clamp(2.5rem,8vw,9rem)] font-bold text-light-text leading-tight mb-8 md:mb-10"
          style={{ letterSpacing: '0.06em' }}
          variants={containerVariants}
        >
          <motion.span className="block" variants={itemVariants}>
            KARTHIK
          </motion.span>
          <motion.span className="block" variants={itemVariants}>
            HOLLENAKOPPA
          </motion.span>
          <motion.span className="block" variants={itemVariants}>
            VEERABHADRAPPA
          </motion.span>
        </motion.h1>

        {/* Subtitle - Static (no typing animation) */}
        <motion.p
          className="text-lg md:text-2xl font-light text-light-text mb-12 md:mb-16 max-w-2xl"
          style={{ letterSpacing: '0.05em' }}
          variants={itemVariants}
        >
          Data Engineer • Analytics Engineer • Builder
        </motion.p>

        {/* Description */}
        <motion.div className="space-y-4 mb-12 max-w-2xl" variants={itemVariants}>
          <p className="text-light-muted text-base md:text-lg leading-relaxed font-light">
            Data Analyst, Web Developer & Innovator based in Berlin, Germany.
          </p>
          <p className="text-light-muted text-base md:text-lg leading-relaxed font-light">
            I build scalable data systems, intelligent analytics platforms, and high-performance web experiences for founders and growing companies.
          </p>
        </motion.div>

        {/* CTA Buttons */}
        <motion.div className="flex flex-col sm:flex-row gap-4" variants={itemVariants}>
          <MagneticButton
            className="text-sm font-semibold text-light-text border border-light-text px-6 py-3 rounded"
            onClick={() => (window.location.href = '#work')}
          >
            View Work
          </MagneticButton>
          <MagneticButton
            className="text-sm font-semibold text-light-text border border-light-text px-6 py-3 rounded"
            onClick={() => (window.location.href = 'mailto:karthikhv018@gmail.com')}
          >
            Get in Touch
          </MagneticButton>
        </motion.div>
      </motion.div>

      {/* Profile Image - No parallax */}
      <motion.div
        className="hidden lg:block absolute right-8 top-1/2 -translate-y-1/2 w-80 h-80 rounded-full overflow-hidden border-2 border-dark-border shadow-2xl"
        initial={{ opacity: 0, scale: 0.8, x: 50 }}
        animate={{ opacity: 1, scale: 1, x: 0 }}
        transition={{ duration: 0.8, ease: 'easeOut', delay: 0.3 }}
        whileHover={{ scale: 1.02 }}
      >
        <img
          src="/profile.jpg"
          alt="Profile"
          className="w-full h-full object-cover"
          loading="eager"
        />
      </motion.div>
    </section>
  );
};

export default HeroSection;
