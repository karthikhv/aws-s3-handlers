'use client';

import React from 'react';
import { motion } from 'framer-motion';
import Button from '../ui/Button';

/**
 * Hero Section
 * Nick Velten inspired design with spaced typography
 * Large, bold, minimal aesthetic
 */
const HeroSection: React.FC = () => {
  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: {
        staggerChildren: 0.15,
        delayChildren: 0.2,
      },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 30 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.8, ease: 'easeOut' },
    },
  };

  return (
    <section className="min-h-screen flex items-center justify-between pt-20 md:pt-0 pb-20 px-4 md:px-8 gap-8">
      <motion.div
        className="flex-1 max-w-2xl"
        initial="hidden"
        animate="visible"
        variants={containerVariants}
      >
        {/* Main Heading - Spaced Typography */}
        <motion.h1
          className="text-5xl md:text-8xl font-bold text-light-text leading-none mb-8 md:mb-12"
          style={{ letterSpacing: '0.12em' }}
          variants={itemVariants}
        >
          karthik hv
        </motion.h1>

        {/* Subtitle */}
        <motion.h2
          className="text-lg md:text-3xl font-semibold text-light-text mb-12 md:mb-16 font-light"
          style={{ letterSpacing: '0.08em' }}
          variants={itemVariants}
        >
          absolute learner<br />
          <span className="text-light-muted">tech enthusiast</span>
        </motion.h2>

        {/* Description */}
        <motion.div className="space-y-6 mb-16" variants={itemVariants}>
          <p className="text-light-muted text-base md:text-lg leading-relaxed max-w-xl font-light">
            Data Analyst, Web Developer & Innovator based in Berlin, Germany.
          </p>
          <p className="text-light-muted text-base md:text-lg leading-relaxed max-w-xl font-light">
            I build scalable data systems, intelligent analytics platforms, and high-performance web experiences for founders and growing companies.
          </p>
        </motion.div>

        {/* CTA Buttons */}
        <motion.div className="flex flex-col sm:flex-row gap-6" variants={itemVariants}>
          <Button
            label="View Work"
            href="#work"
            variant="primary"
            size="lg"
          />
          <Button
            label="Get in Touch"
            href="mailto:karthikhv018@gmail.com"
            variant="secondary"
            size="lg"
          />
        </motion.div>
      </motion.div>

      {/* Profile Image - Right Side */}
      <motion.div
        className="hidden lg:flex flex-1 justify-end"
        initial={{ opacity: 0, x: 30 }}
        animate={{ opacity: 1, x: 0 }}
        transition={{ duration: 0.8, delay: 0.4 }}
      >
        <div className="w-full max-w-sm h-96 md:h-full rounded-lg bg-dark-surface border border-dark-border flex items-center justify-center overflow-hidden">
          <div className="text-light-muted text-center">
            <p className="text-sm">profile image</p>
            <p className="text-xs mt-2">(public/profile.jpg)</p>
          </div>
        </div>
      </motion.div>
    </section>
  );
};

export default HeroSection;
