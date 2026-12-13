import { Component, ChangeDetectionStrategy, inject, ChangeDetectorRef } from '@angular/core';
import { MatInputModule } from '@angular/material/input';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatButtonModule } from '@angular/material/button';
import { FormsModule } from '@angular/forms';
import { AllocationResults } from '../allocation-results/allocation-results';
import { Allocation } from '../allocation';
import { AllocatingService } from '../allocating.service';

@Component({
  selector: 'app-breakout-rooms',
  imports: [AllocationResults, FormsModule, MatFormFieldModule, MatInputModule, MatButtonModule],
  templateUrl: './breakout-rooms.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  styleUrl: './breakout-rooms.scss'
})
export class BreakoutRooms {

  allocatingService: AllocatingService = inject(AllocatingService);
  changeDetectorRef: ChangeDetectorRef = inject(ChangeDetectorRef);
  allocations: Allocation[];
  filteredAllocationList: Allocation[];
  participantsRequested: number;

  constructor() {
    this.allocations = [];
    this.filteredAllocationList = this.allocations;
    this.participantsRequested = 0;
  }
  

  filterResults(numberOfParticipants: string) {
    if (!numberOfParticipants) {
      this.filteredAllocationList = [];
      return;
    }
    this.participantsRequested = parseInt(numberOfParticipants);
    this.allocatingService.getAllocationsByParticipants(this.participantsRequested).then((allocations) => {
      this.filteredAllocationList = allocations.map((allocation) => new Allocation(allocation));
      this.changeDetectorRef.markForCheck();
      console.log(this.filteredAllocationList);
    });
  }
} 
