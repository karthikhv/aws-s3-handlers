'use client';

import React from 'react';
import { motion } from 'framer-motion';

/**
 * Profile Section
 * Nick Velten inspired "About Me" with image and bio layout
 */
const ProfileSection: React.FC = () => {
  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.15, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.6 },
    },
  };

  return (
    <section id="about" className="py-20 md:py-32 border-t border-dark-border">
      <div className="container-max">
        <motion.div
          initial="hidden"
          whileInView="visible"
          viewport={{ once: true, margin: '-100px' }}
          variants={containerVariants}
        >
          {/* Section Title */}
          <motion.h2
            className="text-5xl md:text-7xl font-bold text-light-text mb-16 md:mb-20"
            style={{ letterSpacing: '0.08em' }}
            variants={itemVariants}
          >
            About me
          </motion.h2>

          {/* Two Column Layout */}
          <div className="grid grid-cols-1 md:grid-cols-2 gap-12 md:gap-20">
            {/* Left - Bio Text */}
            <motion.div className="space-y-6" variants={itemVariants}>
              <p className="text-light-muted text-base md:text-lg leading-relaxed font-light">
                Hello! I'm <span className="font-semibold text-light-text">Karthik Hollenakoppa Veerabhadrappa</span>, a Data Analyst and Web Developer based in Berlin, Germany.
              </p>

              <p className="text-light-muted text-base md:text-lg leading-relaxed font-light">
                I started my journey building custom websites, Shopify stores, and e-commerce platforms at a startup. Over time, I transitioned into data engineering and analytics, where I now specialize in scalable ETL/ELT pipelines, ML-ready data platforms, and real-time ingestion systems.
              </p>

              <p className="text-light-muted text-base md:text-lg leading-relaxed font-light">
                Currently pursuing <span className="font-semibold text-light-text">M.Sc. in Data Science</span> at University of Europe for Applied Sciences (2025–2026).
              </p>

              <p className="text-light-muted text-base md:text-lg leading-relaxed font-light">
                I enjoy building intelligent systems that support AI, product analytics, and business decision-making. I work closely with founders and growing teams to scale their technical infrastructure.
              </p>

              {/* Location & Status */}
              <div className="pt-6 space-y-2 border-t border-dark-border">
                <p className="text-sm text-light-muted uppercase tracking-wide font-semibold">Location</p>
                <p className="text-light-text text-base">Berlin, Germany</p>
                <p className="text-sm text-light-muted">Available for consulting & advisory work</p>
              </div>
            </motion.div>

            {/* Right - Image Placeholder */}
            <motion.div
              className="flex items-center justify-center"
              variants={itemVariants}
            >
              <div className="w-full aspect-square bg-dark-surface border border-dark-border rounded-lg flex items-center justify-center">
                <div className="text-center">
                  <p className="text-light-muted text-sm">profile image</p>
                  <p className="text-light-muted text-xs mt-2">(public/profile.jpeg)</p>
                </div>
              </div>
            </motion.div>
          </div>
        </motion.div>
      </div>
    </section>
  );
};

export default ProfileSection;
